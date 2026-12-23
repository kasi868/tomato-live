# Deployment

Nothing here has been deployed by the author of this document; run the check at the end after you deploy.

## One server with HTTPS (recommended)

Any Linux host with Docker, 2 CPUs and 4 GB of memory. Point a domain at it and open ports 80 and 443.

```bash
git clone <your repo> && cd tomato-live && sh scripts/init-env.sh --eval
```

This writes random passwords and the assessment settings. Add to `.env`:

```
DOMAIN=tomato.example.com
LLM_API_KEY=<your key>
```

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

Caddy obtains the certificate and passes SSE through unbuffered. Only ports 80 and 443 are public.

## Container platforms (Render, Railway, Fly and similar)

The image's default command runs migrations, the API and all workers in one container, on `$PORT`. Add managed
PostgreSQL, Redis and RabbitMQ (for example CloudAMQP) and set the variables from `.env.example`. Notes:

- `DATABASE_URL` must start with `postgresql+asyncpg://`.
- Set `FORWARDED_ALLOW_IPS=*` so rate limits see the client's address, not the proxy's.
- Turn off scale-to-zero: sleeping workers cannot expire offers.

## Verify

```bash
curl https://your-host/ready
python scripts/blackbox_check.py https://your-host
python -m scripts.simulator --url https://your-host --orders 300 --window 120
```

## Operate

- **Scale:** `--scale dispatch-worker=4`. All roles are safe to run more than once.
- **Admin account:** `docker compose exec -e ADMIN_EMAIL=… -e ADMIN_PASSWORD=… api python -m scripts.seed`
- **Watch:** `/ready`, `/metrics`, `GET /api/admin/system`. Alert when the dead-letter queue is not empty.
- **After the assessment:** set `EVAL_ENABLED=false` and change both secrets.
