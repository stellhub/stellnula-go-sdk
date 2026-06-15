# StellNula Go SDK

`stellnula-go-sdk` is the Go client SDK for [`stellhub/stellnula-service`](https://github.com/stellhub/stellnula-service), the Stell configuration center service also known as Nebula.

## Positioning

This SDK provides a lightweight Go client for application bootstrap, configuration synchronization, snapshot access, and label-aware configuration delivery.

It does not implement a local configuration center. It delegates configuration resolution and governance rules to `stellnula-service`, then exposes a Go-friendly snapshot API for applications and platform components.

## Capabilities

- Bootstrap synchronization through the StellNula client API.
- Application, environment, cluster, namespace, and group scoped configuration lookup.
- Label-aware bootstrap requests for gray configuration and contextual delivery.
- Snapshot access through entries, map view, and single-key lookup.
- API key based authentication header support.
- Standard library HTTP client with no third-party runtime dependencies.

## Current Status

| Item | Value |
| --- | --- |
| Stability | Early development |
| Language | Go |
| Target service | `stellnula-service` |
| Transport | `net/http` |
| Maintainer | StellHub |

## Installation

```bash
go get github.com/stellhub/stellnula-go-sdk
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	stellnula "github.com/stellhub/stellnula-go-sdk"
)

func main() {
	client, err := stellnula.NewClient(stellnula.Options{
		Endpoint:  "http://localhost:8060",
		AppID:     "example-service",
		Env:       "dev",
		Cluster:   "default",
		Namespace: "default",
		Group:     "default",
		Labels: map[string]string{
			"region": "local",
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	snapshot, err := client.SyncNow(context.Background())
	if err != nil {
		log.Fatal(err)
	}

	if value, ok := snapshot.GetValue("feature.enabled"); ok {
		fmt.Println(value)
	}
}
```

## API Surface

| API | Responsibility |
| --- | --- |
| `NewClient(options)` | Create a StellNula SDK client |
| `SyncNow(ctx)` | Fetch the latest configuration snapshot |
| `Snapshot.Entries` | Return configuration entries |
| `Snapshot.AsMap()` | Return the latest value by config key |
| `Snapshot.GetValue(key)` | Return a single config value |

## Development

Run verification:

```bash
go test ./...
```

## Repository Scope

Future releases can add:

- Watch/long-poll support for live configuration refresh.
- Local snapshot persistence.
- File-based configuration materialization.
- Stronger DTOs aligned with the published StellNula OpenAPI contract.
- Observability hooks for configuration sync latency and error metrics.

## License

The license will be defined before the first stable release.
