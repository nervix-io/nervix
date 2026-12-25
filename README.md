# Nervix
1
Nervix is a realtime relay processing system. It runs a graph of runtime nodes across one or more cluster members, keeps control-plane state strongly consistent, and processes data in a high-performance relaying runtime with selective snapshot-style state persistence and replication.

## Project Status

Nervix is experimental software in active development. It is intended for evaluation, local testing, and design exploration. It is not suitable for real production workloads.

## Documentation

Detailed documentation lives in **The Nervix Book** at
[docs.nervix.io](https://docs.nervix.io/). A downloadable
[PDF edition](https://docs.nervix.io/nervix.pdf) follows the same latest snapshot.

## Quick Start

Start local broker dependencies:

```bash
just deps
```

Run the dashboard:

```bash
just cluster-dashboard
```

The local dashboard uses the `default` user with password `nervix-local-password`.
