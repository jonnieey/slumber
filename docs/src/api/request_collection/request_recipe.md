# Request Recipe

A request recipe defines how to make a particular request. For a REST API, you'll typically create one request recipe per endpoint. Other HTTP tools often call this just a "request", but that name can be confusing because "request" can also refer to a single instance of an HTTP request. Slumber uses the term "recipe" because it's used to render many requests. The word "template" would work as a synonym here, although we avoid that term here because it also refers to [string templates](../../user_guide/templates/index.md).

**The IDs of your folders/recipes must be globally unique.** This means you can't have two recipes (or two folders, or one recipe and one folder) with the same associated key, even if they are in different folders. This restriction makes it easy to refer to recipes unambiguously using a single ID, which is helpful for CLI usage and data storage.

> There is no need to explicitly declare whether a node is a folder or a recipe. Slumber infers based on the presence/absence of the `url` or `method` fields.

## Recipe Fields

| Field            | Type                                                               | Description                                                                   | Default                |
| ---------------- | ------------------------------------------------------------------ | ----------------------------------------------------------------------------- | ---------------------- |
| `name`           | `string`                                                           | Descriptive name to use in the UI                                             | Value of key in parent |
| `method`         | `string`                                                           | HTTP request method                                                           | Required               |
| `url`            | [`Template`](../../user_guide/templates/index.md)                  | HTTP request URL                                                              | Required               |
| `query`          | [`mapping[string, QueryParameterValue]`](./query_parameters.md)    | URL query parameters                                                          | `{}`                   |
| `headers`        | [`mapping[string, Template]`](../../user_guide/templates/index.md) | HTTP request headers                                                          | `{}`                   |
| `authentication` | [`Authentication`](./authentication.md)                            | Authentication scheme                                                         | `null`                 |
| `body`           | [`RecipeBody`](./recipe_body.md)                                   | HTTP request body                                                             | `null`                 |
| `persist`        | `boolean`                                                          | Enable/disable request persistence. [Read more](../../user_guide/database.md) | `true`                 |
| `hooks`          | [`Hooks`](#hooks)                                                  | Shell commands to run around request execution                                 | `{}`                   |

## Hooks

Hooks run shell commands around a request's lifecycle. Each hook is an argv list (`command: [program, arg, ...]`) executed with no shell, in the collection root directory.

### Phases

| Phase            | When it runs                                              | Failure behavior                                      |
| ---------------- | --------------------------------------------------------- | ----------------------------------------------------- |
| `before_send`    | After the request is built, before it is sent             | Fails the request unless `continue_on_error: true`    |
| `after_response` | After a response is received, before finalization         | Marks the exchange as hook-failed unless `continue_on_error: true` |
| `after_complete` | After the request reaches a terminal outcome (finally)    | Does not replace the original request outcome         |

`after_complete` always runs when any hook phase is configured, including when the request is cancelled, fails to send, or a `before_send` hook blocks it.

### Hook fields

| Field               | Type            | Description                                                            | Default |
| ------------------- | --------------- | ---------------------------------------------------------------------- | ------- |
| `command`           | `string[]`      | Command argv. The first element is the program.                        | Required |
| `continue_on_error` | `boolean`       | Continue to the next hook/request step after this hook fails.          | `false`  |

### Hook context

Hooks receive JSON context on stdin. The payload includes `phase`, request metadata, and outcome information for `after_response` and `after_complete` hooks. Hook environment variables also include phase/outcome metadata such as `SLUMBER_HOOK_PHASE`.

### Execution paths

Hooks run consistently for normal TUI sends, resends from history, CLI request execution, and template-triggered/chained request paths. CLI execution surfaces hook phase/status and failure details; hook output is shown on failure and in verbose mode.

### Example

```yaml
requests:
  create_user:
    method: POST
    url: "{{ host }}/users"
    hooks:
      before_send:
        - command: [./scripts/check-auth.sh]
      after_response:
        - command: [./scripts/validate-response.sh]
          continue_on_error: true
      after_complete:
        - command: [./scripts/cleanup.sh]
```

## Folder Fields

Recipes can be organized into folders. This means your set of recipes can form a tree structure. Folders are purely organizational, and don't impact the behavior of their child recipes at all.

| Field      | Type                                                    | Description                         | Default                |
| ---------- | ------------------------------------------------------- | ----------------------------------- | ---------------------- |
| `name`     | `string`                                                | Descriptive name to use in the UI   | Value of key in parent |
| `requests` | [`mapping[string, RequestRecipe]`](./request_recipe.md) | Recipes organized under this folder | `{}`                   |

## Examples

```yaml
requests:
  login:
    name: Login
    method: POST
    url: "{{ host }}/anything/login"
    headers:
      accept: application/json
    query:
      root_access: yes_please
    body:
      type: json
      data:
        {
          "username": "{{ command(['whoami']) }}",
          "password": "{{ prompt(message='Password', sensitive=true) }}",
        }
  fish:
    name: Users
    requests:
      create_fish:
        method: POST
        url: "{{ host }}/fishes"
        body:
          type: json
          data: { "kind": "barracuda", "name": "Jimmy" }

      list_fish:
        method: GET
        url: "{{ host }}/fishes"
        query:
          big: true
```
