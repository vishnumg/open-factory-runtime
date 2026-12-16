//! The egress proxy for runs with a network policy (§5.1), and the relay that
//! lets those runs reach ofr's control server.
//!
//! A policy run's container is on a Docker network of its own with no route
//! out. ofrd listens on that network's gateway, which is the only address the
//! container can reach. The proxy speaks plain HTTP/1.1 proxying: `CONNECT`
//! for HTTPS, which it tunnels without reading, and absolute-form requests for
//! plain HTTP. It checks each requested host against the policy and resolves
//! DNS itself, so the sandbox needs no DNS of its own.

use std::net::SocketAddr;

use ofr_core::Egress;
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// The most a request's head may take.
const MAX_HEAD: usize = 16 * 1024;

/// Serve the proxy on `listener` until the task is aborted.
pub(crate) fn serve(listener: TcpListener, egress: Egress) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                continue;
            };
            let egress = egress.clone();
            tokio::spawn(async move {
                if let Err(e) = handle(client, &egress).await {
                    tracing::debug!(error = %e, "egress proxy connection ended");
                }
            });
        }
    })
}

/// Forward every connection on `listener` to `target`, until the task is aborted.
pub(crate) fn relay(listener: TcpListener, target: SocketAddr) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                continue;
            };
            tokio::spawn(async move {
                if let Ok(mut upstream) = TcpStream::connect(target).await {
                    let _ = copy_bidirectional(&mut client, &mut upstream).await;
                }
            });
        }
    })
}

async fn handle(mut client: TcpStream, egress: &Egress) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(4096);
    let head_len = loop {
        if let Some(i) = find(&buf, b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() >= MAX_HEAD {
            return reply(&mut client, 431, "request head too large").await;
        }
        let mut chunk = [0u8; 4096];
        let n = client.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_len]).into_owned();
    let rest = buf[head_len..].to_vec();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next()) else {
        return reply(&mut client, 400, "malformed request").await;
    };

    if method.eq_ignore_ascii_case("CONNECT") {
        let Some((host, port)) = split_host_port(target, 443) else {
            return reply(&mut client, 400, "CONNECT needs host:port").await;
        };
        if !egress.check(&host) {
            return blocked(&mut client, &host).await;
        }
        let mut upstream = match TcpStream::connect((host.as_str(), port)).await {
            Ok(s) => s,
            Err(e) => return reply(&mut client, 502, &format!("could not reach {host}:{port}: {e}")).await,
        };
        client.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await?;
        if !rest.is_empty() {
            upstream.write_all(&rest).await?;
        }
        copy_bidirectional(&mut client, &mut upstream).await?;
        return Ok(());
    }

    // Plain HTTP: an absolute-form request, sent on in origin form.
    let Some(after) = target.strip_prefix("http://") else {
        return reply(
            &mut client,
            400,
            "only CONNECT and http:// requests go through this proxy",
        )
        .await;
    };
    let (authority, path) = match after.find('/') {
        Some(i) => (&after[..i], &after[i..]),
        None => (after, "/"),
    };
    let Some((host, port)) = split_host_port(authority, 80) else {
        return reply(&mut client, 400, "malformed request target").await;
    };
    if !egress.check(&host) {
        return blocked(&mut client, &host).await;
    }
    let mut upstream = match TcpStream::connect((host.as_str(), port)).await {
        Ok(s) => s,
        Err(e) => return reply(&mut client, 502, &format!("could not reach {host}:{port}: {e}")).await,
    };
    let mut out = format!("{method} {path} {version}\r\n");
    for line in lines {
        let name = line.split(':').next().unwrap_or_default().trim();
        if name.eq_ignore_ascii_case("proxy-connection") || name.eq_ignore_ascii_case("proxy-authorization") {
            continue;
        }
        out.push_str(line);
        out.push_str("\r\n");
    }
    // `out` ends with the blank line that closes the head.
    let out = out.trim_end_matches("\r\n").to_string() + "\r\n\r\n";
    upstream.write_all(out.as_bytes()).await?;
    upstream.write_all(&rest).await?;
    copy_bidirectional(&mut client, &mut upstream).await?;
    Ok(())
}

async fn blocked(client: &mut TcpStream, host: &str) -> std::io::Result<()> {
    reply(
        client,
        403,
        &format!(
            "ofr: egress to {} is blocked by networkPolicy",
            host.to_ascii_lowercase()
        ),
    )
    .await
}

async fn reply(client: &mut TcpStream, status: u16, message: &str) -> std::io::Result<()> {
    let reason = match status {
        400 => "Bad Request",
        403 => "Forbidden",
        431 => "Request Header Fields Too Large",
        _ => "Bad Gateway",
    };
    let body = format!("{message}\n");
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    client.write_all(response.as_bytes()).await?;
    client.shutdown().await
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// `host:port`, `[v6]:port` or a bare host, with `default` as the port.
fn split_host_port(s: &str, default: u16) -> Option<(String, u16)> {
    let (host, port) = if let Some(v6) = s.strip_prefix('[') {
        let (host, rest) = v6.split_once(']')?;
        let port = match rest.strip_prefix(':') {
            Some(p) => p.parse().ok()?,
            None if rest.is_empty() => default,
            None => return None,
        };
        (host.to_string(), port)
    } else {
        match s.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse().ok()?),
            None => (s.to_string(), default),
        }
    };
    (!host.is_empty()).then_some((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_core::EgressPolicy;
    use ofr_ofs::model::NetworkPolicy;
    use std::sync::{Arc, Mutex};

    #[test]
    fn host_and_port() {
        assert_eq!(split_host_port("a.io:443", 80), Some(("a.io".into(), 443)));
        assert_eq!(split_host_port("a.io", 80), Some(("a.io".into(), 80)));
        assert_eq!(split_host_port("[::1]:8", 80), Some(("::1".into(), 8)));
        assert_eq!(split_host_port("[::1]", 80), Some(("::1".into(), 80)));
        assert_eq!(split_host_port(":1", 80), None);
        assert_eq!(split_host_port("a.io:x", 80), None);
    }

    /// An upstream that answers every request with its own request line.
    async fn echo() -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let line = String::from_utf8_lossy(&buf[..n])
                        .lines()
                        .next()
                        .unwrap_or_default()
                        .to_string();
                    let body = format!("upstream saw {line}");
                    let _ = s
                        .write_all(
                            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes(),
                        )
                        .await;
                });
            }
        });
        addr
    }

    async fn proxy(allowed: &[&str]) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
        let seen = Arc::new(Mutex::new(vec![]));
        let s = seen.clone();
        let policy = EgressPolicy::new(
            &NetworkPolicy {
                allowed_hosts: Some(allowed.iter().map(|h| h.to_string()).collect()),
                denied_hosts: None,
            },
            [],
        );
        let egress = Egress::new(policy, move |h| s.lock().unwrap().push(h.to_string()));
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        serve(l, egress);
        (addr, seen)
    }

    async fn send(proxy: SocketAddr, request: &str) -> String {
        let mut s = TcpStream::connect(proxy).await.unwrap();
        s.write_all(request.as_bytes()).await.unwrap();
        let mut out = String::new();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), s.read_to_string(&mut out)).await;
        out
    }

    #[tokio::test]
    async fn forwards_allowed_plain_http_in_origin_form() {
        let up = echo().await;
        let (p, seen) = proxy(&["127.0.0.1"]).await;
        let out = send(
            p,
            &format!(
                "GET http://127.0.0.1:{}/x?y HTTP/1.1\r\nHost: 127.0.0.1\r\nProxy-Connection: keep-alive\r\n\r\n",
                up.port()
            ),
        )
        .await;
        assert!(out.contains("upstream saw GET /x?y HTTP/1.1"), "{out}");
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn tunnels_allowed_connect() {
        let up = echo().await;
        let (p, _) = proxy(&["127.0.0.1"]).await;
        let out = send(
            p,
            &format!(
                "CONNECT 127.0.0.1:{0} HTTP/1.1\r\nHost: 127.0.0.1:{0}\r\n\r\nPING / HTTP/1.1\r\n\r\n",
                up.port()
            ),
        )
        .await;
        assert!(out.starts_with("HTTP/1.1 200 Connection Established"), "{out}");
        assert!(out.contains("upstream saw PING / HTTP/1.1"), "{out}");
    }

    #[tokio::test]
    async fn refuses_other_hosts_and_reports_them() {
        let (p, seen) = proxy(&["crates.io"]).await;
        let out = send(p, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n").await;
        assert!(out.starts_with("HTTP/1.1 403"), "{out}");
        assert!(out.contains("ofr: egress to example.com is blocked by networkPolicy"));
        let out = send(p, "GET http://Example.com/ HTTP/1.1\r\n\r\n").await;
        assert!(out.starts_with("HTTP/1.1 403"), "{out}");
        assert_eq!(*seen.lock().unwrap(), ["example.com"]);
    }
}
