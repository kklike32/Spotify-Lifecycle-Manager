# Dashboard

A static HTML/CSS/JS page that draws charts from one precomputed file, `dashboard_data.json`. The
browser never calls Spotify or AWS APIs and holds no credentials.

The aggregate Lambda writes the file daily; `src/spotify_lifecycle/pipeline/aggregate.py` defines its
format. S3 holds the site and CloudFront serves it.

| File | Purpose |
| --- | --- |
| `index.html`, `styles.css`, `app.js` | The page (charts use Chart.js from a CDN) |
| `dev_proxy.py` | Local server that fetches live data for you |

## Run locally

No data file is committed, so point the proxy at a deployed dashboard. Run it from this folder:

```bash
cd dashboard/site
DASHBOARD_DATA_URL=https://<your-domain>.cloudfront.net/dashboard_data.json python3 dev_proxy.py
```

Open <http://localhost:8000>. Always set `DASHBOARD_DATA_URL`; the built-in default is out of date.

## Build and deploy

From the repo root:

```bash
make dashboard-build            # hashed assets in dashboard/site/dist/
./scripts/deploy.sh dashboard   # build and upload to S3
```

## If it shows "Unable to Load Data"

1. Check that `dashboard_data.json` exists in the dashboard bucket.
2. Check the aggregate Lambda's logs.
3. Check the browser console for fetch errors.

CloudFront can cache the data file for a few minutes.
