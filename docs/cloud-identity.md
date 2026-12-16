# Cloud identity

A factory's `cloudProviders` gives its runs temporary AWS or GCP credentials
without storing any cloud key. `ofrd` acts as an OpenID Connect issuer, the way a
Kubernetes cluster or GitHub Actions does. AWS and GCP trust its signed tokens
and exchange them for short-lived credentials.

```yaml
# factory.yaml
cloudProviders:
  aws:
    roleArn: arn:aws:iam::123456789012:role/ofr-deploy
  gcp:
    projectNumber: "123456789012"
    workloadIdentityFederationPoolId: ofr
    workloadIdentityFederationProviderId: ofrd
    serviceAccountEmail: deploy@my-project.iam.gserviceaccount.com   # optional
```

## Requirements

- `ingress_listen` and an `https://` `ingress_url` in `ofrd.toml`. The issuer URL
  is `<ingress_url>/oidc`. AWS fetches the issuer's keys from that URL, so for
  AWS it must be reachable from the internet. See
  [Exposing the ingress](public-ingress.md).
- A run that asks for cloud identity without an HTTPS `ingress_url` ends as
  `ERROR` and says so.

## Setting up the trust

`ofr identity` prints everything AWS and GCP need for a factory:

```console
$ ofr identity --factory ofr-dev
issuer: https://ofr.example.com/oidc
subjects:
  factory:ofr-dev:worker:foreman
  factory:ofr-dev:worker:implement
...
```

It then prints, for each provider the factory declares:

- **AWS:** the steps to add the issuer as an IAM OpenID Connect identity
  provider with audience `sts.amazonaws.com`, and a trust policy for the role
  that allows `sts:AssumeRoleWithWebIdentity` for the factory's subjects.
- **GCP:** the `gcloud iam workload-identity-pools providers create-oidc`
  command, with an attribute condition that admits only this factory's tokens.
  When GCP cannot reach the issuer, as on a laptop without a public URL, save
  `ofr identity --jwks` to a file and pass it with `--jwk-json-path`.

Narrow a trust policy to one worker by matching its exact subject, such as
`factory:ofr-dev:worker:deploy`. Every factory on one `ofrd` shares the issuer,
so always match on the subject or the `factory` claim.

## Inside a run

| Provider | Variables | Files |
| --- | --- | --- |
| AWS | `AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_SESSION_NAME` (`ofr-<run id>`) | `/run/ofr/identity/aws-token` |
| GCP | `GOOGLE_APPLICATION_CREDENTIALS`, `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` | `/run/ofr/identity/gcp-credentials.json`, `/run/ofr/identity/gcp-token` |

These are the variables Warp sets, and the AWS SDKs, the `aws` CLI, the Google
Cloud SDKs and `gcloud` read them without further setup. The files belong to the
agent user, mode `0600`.

## Tokens

| Claim | Value |
| --- | --- |
| `iss` | `<ingress_url>/oidc` |
| `sub` | `factory:<factory>:worker:<worker>` |
| `aud` | `sts.amazonaws.com` for AWS; the provider's full resource name for GCP |
| `factory`, `worker`, `task_id`, `run_id` | The run the token was issued to |
| `exp` | One hour after issue |

`ofrd` rewrites each token every 30 minutes while the run is active, and stops
when the run ends. Tokens are signed with RS256. The signing key is created on
first start at `<data_dir>/oidc-signing-key.der` (owner-only). The public key is
served at `<ingress_url>/oidc/jwks.json` and the discovery document at
`<ingress_url>/oidc/.well-known/openid-configuration`.

## With a network policy

Under a `networkPolicy`, the token exchange endpoints are platform hosts:
`sts.amazonaws.com` for AWS, and `sts.googleapis.com` and
`iamcredentials.googleapis.com` for GCP. The cloud APIs a run then calls, such as
`s3.amazonaws.com`, and regional STS endpoints must be in `allowedHosts`.
