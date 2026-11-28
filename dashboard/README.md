# Terrarium dashboard

Explore Trifolium's follower data and check progress across Capensis, Cordata, Helix, and Trifolium. The sandbox compares a proposed set of watched accounts and a threshold with a live cluster. Each preview leaves the cluster configuration and published lists alone.

## Connect your services

The dashboard serves React and the API from one Go process. The browser connects to the dashboard. The dashboard reads each configured daemon's metrics endpoint, queries Prometheus for history, and sends sandbox requests to Trifolium's analytics listener. It runs without a database volume or Bluesky credentials.

Enable `analytics.enabled` on the Trifolium release to expose its cluster-internal analytics Service on port 9091. Enable `metrics.enabled` on each daemon you want to monitor. Configure the dashboard with the base URLs of those services. Omit services you do not run.

For example, with a Trifolium release named `clover` in the same namespace:

```yaml
trifoliumAnalytics: http://clover-trifolium-analytics:9091
services:
  trifolium: http://clover-trifolium-metrics:9090
prometheus: http://prometheus.monitoring:9090
```

Install from the repository root, substituting your values file and namespace:

```sh
helm upgrade --install terrarium-dashboard dashboard/charts/dashboard -f dashboard-values.yaml
kubectl port-forward service/terrarium-dashboard 8080:8080
```

Open `http://localhost:8080`. The chart creates a ClusterIP Service. Keep the dashboard and analytics listener private or put authentication in front of them.

## Run locally

Install Bun and the Go version in `go.mod`, then build the web assets:

```sh
(cd dashboard/web && bun install --frozen-lockfile && bun run build)
go run ./cmd/dashboard --listen=127.0.0.1:8080 \
  --trifolium-analytics=http://localhost:9091 \
  --trifolium=http://localhost:9090
```

Use `go run ./cmd/dashboard --help` for all connection flags. Run `bun run lint`, `bun run format:check`, and `bun run build` from `dashboard/web` to check frontend changes. The production image contains the compiled Go server and static assets. Build it with `docker build -f dashboard/Dockerfile .`.

## Read a sandbox result

“Qualifies now” uses the live cluster settings and the follow records Trifolium has checked. “On list now” counts the members Trifolium last recorded as published. The join and leave counts compare eligibility under the live and proposed settings using the same snapshot.

A new watched account starts a preview-only follower check. Trifolium consults its follower indexes and checks candidate follows at their PDSes. A check has a five-minute budget and considers up to 2,000 candidates. A partial result can change as more evidence becomes available. Preview candidates stay in memory and never enter the live cluster configuration.

The duplication view counts how many accounts would fall below the proposed threshold if you removed one watched account. Shared-follower percentages use the row account's audience as the denominator. These charts describe follow relationships. They do not measure anyone's behavior.
