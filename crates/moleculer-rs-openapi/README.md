# moleculer-rs-openapi

An OpenAPI 3.1 document of the HTTP API of a [Moleculer](https://moleculer.services) cluster, built while it runs, and a Swagger UI page for it. Part of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs); add it next to `moleculer-rs`.

```rust,ignore
use moleculer_rs_openapi::OpenApi;

broker.add_service(OpenApi::new().info(json!({ "title": "Shop", "version": "1.0.0" }))).await?;
```

With `auto_aliases` on a gateway route at `/api`, the document is at `/api/openapi/openapi.json` and the UI at `/api/openapi/ui`. Without auto aliases, add the aliases `GET /openapi/openapi.json` → `openapi.generateDocs` and `GET /openapi/ui` → `openapi.ui`. `OpenApi::generate(&broker)` returns the document to write it to a file.

An `operationId` that would repeat gets the method as a suffix.

The document shows your API to whoever reaches these two paths: protect them as you would any route.

## What is listed

The aliases of every service with a `listAliases` action (`moleculer-rs-web` and moleculer-web) that point at a `published` action, on Rust and Node.js nodes. An action, a route or an alias with `openapi: false` is left out.

## Describing an operation

The action's `params` (fastest-validator) give the path, query and body schemas, with `$$t` or `description` as text and `$$oa` for extra keys (`$$oa.in` moves a parameter to `query`, `header`, `cookie` or, for POST, PUT and PATCH, `body`). An action that reads a typed struct without declaring `params` has no input schema.

`openapi` objects add the rest (`summary`, `description`, `tags`, `security`, `responses`, `response`, `requestBody`, `parameters`, `queryParameters`, `pathParameters`, `components`), in the names of [@spailybot/moleculer-auto-openapi](https://github.com/spailybot/moleculer-auto-openapi). Later wins: this service's `document`, the gateway's `settings.openapi`, the route, the alias, the action's service `settings.openapi`, the action.

```rust,ignore
#[action(rest = "GET /:id", openapi = json!({ "summary": "Get a user" }))]
```

## Limits

- The Rust gateway does not publish its routes, so `openapi` on a route or an alias, and the upload body of a `multipart:` or `stream:` alias, are read from moleculer-web gateways only. Behind a Rust gateway, write them on the action.
- Differences from the Node.js package: an operation without a tag is tagged with its service, and the summary is the given one or the action's name, which is also in `x-moleculer-action`. Its `$$` shortcuts such as `$$title`, custom mappers, the OAuth2 redirect page and caching are not there.
- An optional part of a path (`{/:ext}`) is listed as present: OpenAPI has no optional path parameter.
