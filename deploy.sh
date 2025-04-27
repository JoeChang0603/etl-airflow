docker compose down

mkdir -p ./logs
sudo chown -R 50000:0 ./logs

tailscale set --exit-node=

docker compose up --build -d

tailscale set --exit-node=airflow
