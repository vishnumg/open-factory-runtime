//! The subnets of policy runs' networks.
//!
//! Left to itself, Docker gives each network a /16 to /20 from its default
//! address pools, which hold only 31, so a few dozen policy runs exhaust them.
//! A run's network holds one container and the gateway ofrd listens on, so
//! ofrd gives each a /29 of its own from one range instead: a /16 holds 8,192.

use std::fmt;
use std::net::Ipv4Addr;
use std::str::FromStr;

/// The prefix length of each run's subnet: 8 addresses, 6 usable.
pub const RUN_PREFIX: u8 = 29;

/// The range ofrd takes run subnets from when ofrd.toml names none.
pub const DEFAULT_RANGE: &str = "10.213.0.0/16";

/// An IPv4 subnet, as `a.b.c.d/n`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Subnet {
    base: u32,
    prefix: u8,
}

impl Subnet {
    fn size(self) -> u64 {
        1u64 << (32 - u32::from(self.prefix))
    }

    fn end(self) -> u64 {
        u64::from(self.base) + self.size()
    }

    fn overlaps(self, other: Subnet) -> bool {
        u64::from(self.base) < other.end() && u64::from(other.base) < self.end()
    }

    /// How many run subnets this range holds.
    pub fn runs(self) -> u64 {
        self.size() >> (32 - u32::from(RUN_PREFIX))
    }

    /// The run subnets in this range that overlap none of `taken`, in order.
    pub fn free(self, taken: &[Subnet]) -> impl Iterator<Item = Subnet> + '_ {
        let step = 1u64 << (32 - u32::from(RUN_PREFIX));
        (0..self.runs())
            .map(move |i| Subnet {
                base: (u64::from(self.base) + i * step) as u32,
                prefix: RUN_PREFIX,
            })
            .filter(move |s| !taken.iter().any(|t| t.overlaps(*s)))
    }

    /// The first usable address, which Docker makes the gateway.
    pub fn gateway(self) -> Ipv4Addr {
        Ipv4Addr::from(self.base + 1)
    }
}

impl fmt::Display for Subnet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", Ipv4Addr::from(self.base), self.prefix)
    }
}

impl FromStr for Subnet {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let (addr, prefix) = s
            .split_once('/')
            .ok_or_else(|| format!("`{s}` is not an IPv4 subnet such as {DEFAULT_RANGE}"))?;
        let addr: Ipv4Addr = addr
            .parse()
            .map_err(|_| format!("`{s}` is not an IPv4 subnet such as {DEFAULT_RANGE}"))?;
        let prefix: u8 = prefix
            .parse()
            .ok()
            .filter(|p| *p <= 32)
            .ok_or_else(|| format!("`{s}` has no prefix length from 0 to 32"))?;
        let mask = if prefix == 0 {
            0
        } else {
            u32::MAX << (32 - u32::from(prefix))
        };
        let base = u32::from(addr);
        if base & !mask != 0 {
            return Err(format!(
                "`{s}` has host bits set; the subnet starts at {}/{prefix}",
                Ipv4Addr::from(base & mask)
            ));
        }
        Ok(Subnet { base, prefix })
    }
}

/// A range for run subnets: a subnet with room for at least one /29.
pub fn range(s: &str) -> Result<Subnet, String> {
    let r: Subnet = s.parse()?;
    if r.prefix > RUN_PREFIX {
        return Err(format!("`{s}` is smaller than one run's /{RUN_PREFIX}"));
    }
    Ok(r)
}

/// The host's own IPv4 routes, such as a LAN or a VPN, from
/// `/proc/net/route`, so a run's subnet never hides one. Docker checks these
/// for its own pools but not for a subnet it is given. The default route is
/// left out, and so is everything when the file cannot be read.
pub fn host_routes() -> Vec<Subnet> {
    std::fs::read_to_string("/proc/net/route")
        .map(|t| parse_routes(&t))
        .unwrap_or_default()
}

fn parse_routes(table: &str) -> Vec<Subnet> {
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let cols: Vec<&str> = line.split_whitespace().collect();
            // Iface Destination Gateway Flags RefCnt Use Metric Mask ...
            let dest = u32::from_str_radix(cols.get(1)?, 16).ok()?;
            let mask = u32::from_str_radix(cols.get(7)?, 16).ok()?;
            // The kernel prints network-order bytes as a native integer.
            let (dest, mask) = (
                u32::from_be_bytes(dest.to_ne_bytes()),
                u32::from_be_bytes(mask.to_ne_bytes()),
            );
            (mask != 0 && mask.leading_ones() == mask.count_ones()).then(|| Subnet {
                base: dest & mask,
                prefix: mask.count_ones() as u8,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Subnet {
        v.parse().unwrap()
    }

    #[test]
    fn a_slash_16_holds_8192_runs() {
        assert_eq!(range(DEFAULT_RANGE).unwrap().runs(), 8192);
    }

    #[test]
    fn free_subnets_skip_those_in_use() {
        let r = range("10.213.0.0/27").unwrap();
        let taken = [s("10.213.0.8/29"), s("172.17.0.0/16")];
        let free: Vec<String> = r.free(&taken).map(|s| s.to_string()).collect();
        assert_eq!(free, ["10.213.0.0/29", "10.213.0.16/29", "10.213.0.24/29"]);
        assert_eq!(s("10.213.0.16/29").gateway(), Ipv4Addr::new(10, 213, 0, 17));
    }

    #[test]
    fn a_wider_network_in_use_covers_every_run_subnet_inside_it() {
        let r = range("10.213.0.0/28").unwrap();
        assert_eq!(r.free(&[s("10.0.0.0/8")]).count(), 0);
    }

    #[test]
    fn host_routes_come_from_the_kernel_table() {
        let table = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n\
                     eth0\t00000000\t0102A8C0\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
                     eth0\t0002A8C0\t00000000\t0001\t0\t0\t100\t00FFFFFF\t0\t0\t0\n\
                     tun0\t0000D50A\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0\n";
        let routes: Vec<String> = parse_routes(table).iter().map(|s| s.to_string()).collect();
        if cfg!(target_endian = "little") {
            assert_eq!(routes, ["192.168.2.0/24", "10.213.0.0/16"]);
        }
    }

    #[test]
    fn bad_ranges_say_why() {
        assert!(range("10.213.0.1/16").unwrap_err().contains("host bits"));
        assert!(range("10.213.0.0/30").unwrap_err().contains("smaller"));
        assert!(range("10.213.0.0").unwrap_err().contains("not an IPv4 subnet"));
        assert!(range("10.213.0.0/33").unwrap_err().contains("prefix length"));
    }
}
