# App replay

Build: `rust/app/target/release/t3.exe --desktop 'D:\t3_rust\t3code\rust\authed\fixture-home' --port 47831`

Passed: 37/38

Fallback rate: 76.3% (29/38 cases answered by the original)

## Distinct differences

| Cases | Id | Where | Kind |
| ---: | --- | --- | --- |
| 1 | `e06d529c` | `header set-cookie` | text |

## Failing cases

### authed-browser-session-bootstrap

Arguments: `POST /api/auth/browser-session`

at header set-cookie, line 1, column 18, char 17: expected "…3_session_47831=⟨⟩", got "…3_session_47831=⟨[⟩..]; Path=/; Exp…"

header set-cookie:

```diff
- t3_session_47831=[..]; Path=/; Expires=Wed, 06 Jan 2027 [..] GMT; HttpOnly; SameSite=Lax
+ t3_session_47831=[..]; Path=/; Expires=Thu, 07 Jan 2027 [..] GMT; HttpOnly; SameSite=Lax
```
