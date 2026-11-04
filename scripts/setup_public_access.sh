#!/bin/bash
# Quick setup script for M2 public access with authentication

set -e

echo "🔐 M2 Security Configuration Setup"
echo "=================================="
echo ""

# Check if .env exists
if [ ! -f .env ]; then
    echo "❌ .env file not found. Please copy from .env.example first."
    exit 1
fi

# Generate missing/placeholder JWT credentials without displaying secrets.
chmod 600 .env
python3 - <<'PYTHON'
import os
import re
import secrets
from pathlib import Path

path = Path(".env")
lines = path.read_text().splitlines()
values = {}
for line in lines:
    match = re.match(r"^\s*(?:export\s+)?(API_AUTH_USERNAME|API_AUTH_PASSWORD|API_JWT_SECRET)\s*=(.*)$", line)
    if match:
        value = match[2].strip()
        quoted = re.fullmatch(r"""(['"])(.*?)\1\s*(?:#.*)?""", value)
        if quoted:
            value = quoted[2]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
        values[match[1]] = value

updates = {}
if not values.get("API_AUTH_USERNAME"):
    updates["API_AUTH_USERNAME"] = "admin"
if values.get("API_AUTH_PASSWORD", "") in {
    "", "changeme", "replace-me", "your-secure-password-here",
    "your-long-unique-password",
}:
    updates["API_AUTH_PASSWORD"] = secrets.token_urlsafe(48)
secret = values.get("API_JWT_SECRET", "")
if len(secret) < 32 or secret == (
    "your-independent-random-signing-secret-at-least-32-characters"
):
    updates["API_JWT_SECRET"] = secrets.token_urlsafe(48)

result = []
for line in lines:
    match = re.match(r"^\s*(?:export\s+)?(API_AUTH_ENABLED|API_AUTH_USERNAME|API_AUTH_PASSWORD|API_JWT_SECRET)\s*=", line)
    if match and (match[1] == "API_AUTH_ENABLED" or match[1] in updates):
        continue
    result.append(line)
result.extend(f"{key}={value}" for key, value in updates.items())
path.write_text("\n".join(result) + "\n")
os.chmod(path, 0o600)
PYTHON
echo "✅ JWT configuration ready. View credentials in .env (permissions 600)."

echo ""
echo "📋 Current Configuration:"
echo "  - Frontend: 0.0.0.0:8080 (Public)"
echo "  - API:      127.0.0.1:8000 (Local Only, Auth Required)"
echo "  - Database: 127.0.0.1:5432 (Local Only)"
echo "  - Redis:    Internal Only"
echo ""

# Get server IP
SERVER_IP=$(curl -s ifconfig.me 2>/dev/null || echo "Unable to detect")
if [ "$SERVER_IP" != "Unable to detect" ]; then
    echo "🌐 Server Public IP: $SERVER_IP"
    echo ""
    echo "📍 Access URLs:"
    echo "  Frontend: http://$SERVER_IP:8080"
    echo "  API: via http://$SERVER_IP:8080/api/ (Auth Required)"
    echo "  API Docs: localhost:8000/docs (Local Only; requires API_DOCS_ENABLED=true)"
    echo ""
fi

echo "🔑 Login credentials: see API_AUTH_USERNAME and API_AUTH_PASSWORD in .env"
echo ""

read -p "Rebuild and restart services now? (y/N) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "🔄 Rebuilding API service..."
    docker compose build api

    echo "🔄 Restarting services..."
    docker compose restart api backend

    echo ""
    echo "⏳ Waiting for services to be ready..."
    sleep 8

    echo "✅ Services restarted!"
    echo ""
    echo "🧪 Testing configuration..."

    # Test health endpoint (no auth)
    if curl -s http://localhost:8000/health | grep -q "ok"; then
        echo "  ✅ Health check: OK"
    else
        echo "  ❌ Health check: FAILED"
    fi

    # Test API without auth (should fail)
    if [ "$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8000/api/v1/instruments)" = "401" ]; then
        echo "  ✅ Authentication: ENABLED"
    else
        echo "  ⚠️  Authentication: May not be working"
    fi

    echo ""
    echo "✅ Setup complete!"
    echo ""
    echo "📖 See docs/SECURITY_CONFIG.md for detailed usage guide."
else
    echo "Skipped restart. Run 'docker compose restart api backend' when ready."
fi
