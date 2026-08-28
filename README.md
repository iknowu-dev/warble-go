# warble Go SDK — error reporting

Zero-dependency (pure stdlib). Reports panics and errors to a warble error-tracking
endpoint. Reporting never breaks the caller: transport errors and marshal failures
are swallowed, a same-error burst is throttled at the source.

## Install

```go
import "github.com/iknowu-dev/warble-go"
```

## Init once

```go
wc := warble.New(
    "https://feedback.example.com", // warble base URL
    "myapp",                       // project slug (must match warble config)
    os.Getenv("WARBLE_INGEST_KEY"),// project ingest_key
)
// Tag every error with which deployment reported it — shown as the "Source"
// column on the dashboard so you can tell one server/domain from another.
wc.SetServer("test.myapp.com")
```

## Gin middleware (copy-paste)

The SDK is framework-free on purpose; the Gin glue is trivial:

```go
func WarbleMiddleware(wc *warble.Client) gin.HandlerFunc {
    return func(c *gin.Context) {
        defer func() {
            if r := recover(); r != nil {
                wc.CapturePanic(r, warble.Ctx{
                    "method": c.Request.Method,
                    "path":   c.FullPath(),
                    "ip":     c.ClientIP(),
                })
                c.AbortWithStatus(http.StatusInternalServerError)
            }
        }()
        c.Next()
        // Capture handler-recorded errors (c.Error(err)) and 5xx responses.
        if len(c.Errors) > 0 {
            for _, e := range c.Errors {
                wc.CaptureError(e.Err, warble.Ctx{
                    "method": c.Request.Method,
                    "path":   c.FullPath(),
                    "status": c.Writer.Status(),
                })
            }
        }
    }
}

// register FIRST so it wraps everything:
r.Use(WarbleMiddleware(wc))
```

## Manual capture

```go
if err != nil {
    wc.CaptureError(err, warble.Ctx{"order_id": id})
    return err
}
```

## Goroutines

```go
go func() {
    defer wc.Recover() // reports the panic, then re-panics (behavior unchanged)
    // ...
}()
```

## What warble does with it

Events with the same fingerprint (error type + failing file:line) group into one
**issue**: count + first/last-seen roll up, raw events roll off after 7 days. A new
or reopened issue fires one Mattermost alert. View issues in the **Lookout**
console at `<baseURL>/lookout?project=myapp` or via the `list_errors` MCP tool.
