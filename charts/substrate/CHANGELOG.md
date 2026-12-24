# Changelog

The user-visible changes to the `substrate` chart: values, defaults, rendered objects and upgrade steps. The chart version is the release version.

## Unreleased

### Added

- The first version of the chart, as a preview for new installs only.
- `ateController.atunnelClientIdentity` sets the SPIFFE ID that each worker admits on actor ingress, for an ingress router that replaces the router of this release.
- `atenetRouter.standalone.enabled` runs the router without a proxy. It serves ext_proc over mTLS on port 50051 to the proxies that `atenetRouter.standalone.allowedSPIFFEIDs` lists.
