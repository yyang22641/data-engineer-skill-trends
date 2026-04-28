# Connection and Permission Tests

Use this folder to verify what your Snowflake teaching account can and cannot do before building more pipeline features.

These checks are intended to answer one practical question: can this account run the pipeline components in this repository without changing the code path?

## What is tested
- Required environment variables for Snowflake.
- Snowflake connectivity and `USE warehouse/database/schema` context switches.
- Capability probes (create/drop):
  - schema
  - table
  - view
  - file format
  - stage
  - procedure
  - stream
  - task
- dbt environment checks:
  - `dbt` CLI availability
  - project/profile files
  - `dbt debug`

## Authentication modes
- `SNOWFLAKE_AUTHENTICATOR=snowflake`: standard username/password.
- `SNOWFLAKE_AUTHENTICATOR=username_password_mfa`: native Snowflake MFA with a supported passcode method.
- `SNOWFLAKE_AUTHENTICATOR=externalbrowser`: browser-based login; useful when the account uses passkey/SSO and blocks direct connector MFA.
- `SNOWFLAKE_PRIVATE_KEY_PATH=/absolute/path/to/key.p8`: key-pair authentication using the RSA public key registered on the Snowflake user. `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` is optional.
- `SNOWFLAKE_PROGRAMMATIC_ACCESS_TOKEN=<token secret>`: use a Snowflake PAT as the driver password; this bypasses MFA prompts but still depends on token/network policy rules.

If your account only has passkey/WebAuthn enrolled, prefer `externalbrowser` or add a TOTP/Duo-style MFA method.
For PATs, you need the token secret shown at generation time, not just the token name in the UI.
For key-pair auth, the private key file must match the public key fingerprint shown on the Snowflake user.

## Run
```bash
python -m connection_tests.run_connection_checks
```

## Useful flags
```bash
# Skip dbt checks
python -m connection_tests.run_connection_checks --skip-dbt

# Skip capability create/drop probes
python -m connection_tests.run_connection_checks --skip-capabilities

# CI style (non-zero exit if any FAIL)
python -m connection_tests.run_connection_checks --strict

# Custom report output
python -m connection_tests.run_connection_checks --json-out connection_tests/reports/my_report.json
```

## Output
- Console summary with `PASS/FAIL/WARN/SKIP` per check.
- JSON report under `connection_tests/reports/`.

## Notes for teaching accounts
- It is normal to fail some CREATE probes (`TASK`, `STREAM`, `PROCEDURE`) under restricted classroom roles.
- Keep the report file and use it as a capability matrix for project planning.
