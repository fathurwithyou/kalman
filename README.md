# LabSense

LabSense adalah putaran DataOps–MLOps otomatis untuk mendeteksi sensor rusak pada data Intel Berkeley Research Lab (54 *mote*; yang dipakai 28 Februari–23 Maret 2004). Data diputar ulang sebagai aliran langsung, lalu melewati tahapan berikut:

1. validasi kontrak dan *quality gate*;
2. fitur jendela 5 menit;
3. model yang dilatih, didaftarkan, dan dipromosikan melalui *gate*;
4. *scorer* yang menilai setiap jendela dan mengirim *alert* ke *webhook*, serta API *serving* untuk prediksi langsung;
5. deteksi *drift* yang memicu pelatihan ulang.

Semua komponennya sumber terbuka dan berjalan di Kubernetes lokal (k3d).

- Video demo: *(tautan menyusul)*

## Data

Dataset tidak disertakan di repo. Letakkan `dataset.zip` dari LMS di akar repo, lalu bangkitkan splits:

```bash
unzip -o dataset.zip -d data/raw
python3 scripts/split.py data/raw/data_shared.txt data/splits
```

## Prasyarat

Docker (minimal 15 GB ruang disk kosong), [k3d](https://k3d.io/) 5.x, `kubectl`, `make`, dan `openssl`. Tidak ada paket Python yang dipasang di mesin *host*.

## Menjalankan dari keadaan bersih

```bash
make up
```

Perintah ini menjalankan empat langkah:

1. membuat klaster k3d `labsense` (Traefik di `localhost:8080`);
2. membangun *image* dan mengimpornya ke klaster;
3. membuat `k8s/secrets.env` dengan kata sandi acak bila berkas itu belum ada;
4. menerapkan manifes dan menunggu hingga *Job* `init` selesai.

*Job* `init` membuat *bucket* S3 dan *stream* JetStream, lalu melatih serta mempromosikan model pertama. Setelah itu semua *Deployment* siap.

Jika `pyproject.toml` diubah, perbarui `uv.lock` lebih dulu dengan `make lock`. Perintah itu berjalan di dalam kontainer.

| Antarmuka | Alamat |
|---|---|
| Grafana (dasbor LabSense) | http://grafana.localhost:8080 (admin / `GF_SECURITY_ADMIN_PASSWORD` di `k8s/secrets.env`) |
| MLflow (eksperimen dan *registry*) | http://mlflow.localhost:8080 |
| Prefect (*flow* `pipeline`) | http://prefect.localhost:8080 |
| Prometheus | http://prometheus.localhost:8080 |
| *Serving* (`/predict`, `/healthz`, `/metrics`) | http://serve.localhost:8080/docs |
| *Webhook* (*alert* dan notifikasi) | http://webhook.localhost:8080/received |

## Memutar aliran dan menyuntikkan kerusakan

```bash
make stream                 # mulai sesi baru: titik awal acak, seed tercatat, 60x waktu nyata
make inject CASE=C01        # pasang scenarios/C01.yaml tanpa restart (hot reload)
make clear                  # cabut skenario
make session                # lima sesi terakhir: session_id, seed, titik awal
make check SESSION=<id>     # tabel lulus/gagal: baseline + semua skenario dalam truth log sesi itu
make check SESSION=<id> CASES=C10
make c11                    # C11: flow gagal -> webhook diberi tahu -> rerun -> jumlah baris sama
make stop                   # hentikan streamer
```

Setiap sesi dapat diputar ulang persis dengan `python -m labsense.streamer --replay <session_id>`. Semua perubahan yang disuntikkan tercatat di tabel `truth_log`.

## Konfigurasi

- `k8s/config.env` menjadi ConfigMap untuk nilai nonrahasia. Isinya variabel `LABSENSE_*` milik kita serta variabel standar pustaka: `PG*` untuk libpq, `MLFLOW_*`, dan `PREFECT_*`.
- `k8s/secrets.env` menjadi Secret. Templatnya `k8s/secrets.env.example`, dan berkas ini tidak masuk Git.
- [labsense/config.py](labsense/config.py) mendaftar setiap variabel `LABSENSE_*` beserta nilai bawaannya.
- Ambang kontrak data dan aturan kualitas sengaja tidak dapat dikonfigurasi saat berjalan. Nilainya ada di [labsense/contract.py](labsense/contract.py) dan diubah melalui *review* kode.

Nama ConfigMap dan Secret yang dibangkitkan mengandung *hash* isi, sehingga `make deploy` setelah perubahan konfigurasi otomatis menjalankan ulang *pod* yang memakainya.

## Struktur repositori

```
labsense/    config, contract, features, registry: definisi bersama
             streamer/ ingest/ pipeline/ training/ scorer/ serving/ webhook/ chaos/: satu subpaket per proses
scenarios/   skenario chaos C01–C10 (YAML, dimuat ulang tanpa restart)
k8s/         manifes Kustomize, schema.sql, config.env, monitoring/ (Prometheus, Grafana)
data/        mote_locs.txt (splits dibangkitkan oleh scripts/split.py, tidak masuk Git)
tests/       uji kontrak, fitur, dan skenario injeksi
```

## Pengembangan

```bash
make test    # pytest di dalam kontainer uv
make lint    # ruff format --check + ruff check + ty check
```

GitLab CI menjalankan `lint`, `test` (dengan `uv sync --locked`), dan membangun *image*.
