
claude --debug --verbose --dangerously-skip-permissions --permission-mode acceptEdits
set ANTHROPIC_BASE_URL=http://localhost:8000/

$env:ANTHROPIC_BASE_URL = "http://localhost:8000/"



● The app is working correctly:

- Build: BUILD SUCCESSFUL
- Server started: listening on http://localhost:9999
- Proxy forwarding: → https://api.anthropic.com:443
- Traffic proxied: A POST to /v1/messages was forwarded to Anthropic's API and returned a real 401 authentication_error response (as expected — no API key was supplied)

The proxy is fully operational. Run it with:
./gradlew run --args="start --port 8000 --verbose"

