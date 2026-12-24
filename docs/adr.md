# Architecture Decision Records — LabSense

Satu entri per komponen. Format: konteks, keputusan, alternatif, alasan, konsekuensi. Semua ADR berstatus **diterima** (Desember 2026).

---

## ADR-01 Platform: Kubernetes lokal dengan k3d dan Kustomize

- **Konteks.** Spesifikasi meminta *one-command start* dari keadaan bersih di laptop dengan ruang disk terbatas, tetapi perilakunya harus mendekati produksi: *probe*, *restart*, *rollout*, dan volume persisten.
- **Keputusan.** Kami memakai k3d (k3s di dalam Docker) beserta Traefik bawaan dan penyimpanan local-path. Manifesnya YAML biasa yang disusun dengan Kustomize (`configMapGenerator`/`secretGenerator`). Setiap servis aplikasi punya *image* sendiri dari satu `uv.lock` (ADR-14), ditambah `labsense-mlflow` khusus MLflow *server* (ADR-09). Prefect *server* memakai *image* resmi (ADR-08).
- **Alternatif.** Docker Compose (tanpa *probe*, *rollout*, dan *Job*), kind (tanpa *ingress* dan penyimpanan bawaan), serta Helm (*templating* yang belum diperlukan untuk satu lingkungan).
- **Alasan.** Primitif Kubernetes langsung dipakai untuk kebutuhan tugas: StatefulSet untuk komponen *stateful*, *Job* untuk *bootstrap*, *readiness probe* untuk "model belum siap", dan *hash* ConfigMap untuk *rollout* otomatis saat konfigurasi berubah. MLflow *server* dipisah karena dependensinya (Flask, SQLAlchemy, Alembic, matplotlib) tidak dibutuhkan proses lain.
- **Konsekuensi.** Jumlah replika diatur per layanan (ADR-15). *Job* `init` bersifat *immutable* sehingga Terraform menggantinya bila *template*-nya berubah (ADR-16). Setiap langkahnya idempoten, dan pelatihan ulang dijaga oleh *gate*.

## ADR-02 Streamer: pemutar ulang dengan injeksi yang dimuat ulang tanpa restart

- **Konteks.** Spesifikasinya: kecepatan minimal 60×, titik awal acak dengan *seed* tercatat, skenario dapat diubah tanpa restart, dan ada *truth log*.
- **Keputusan.** Servis `streamer` membaca *split* `stream` dan memilih baris awal dari `Random(seed)`. Jeda antarbaris mengikuti waktu kejadian dibagi faktor percepatan, dengan batas `max_sleep`. Berkas skenario di-*poll* setiap detik dan divalidasi dengan Pydantic. Setiap pesan yang diubah dicatat ke `truth_log`, dan setiap sesi ke `sessions`.
- **Alternatif.** Mengirim ulang berkas mentah tanpa jeda, atau mengatur skenario lewat API HTTP.
- **Alasan.** *Polling* berkas paling sederhana untuk pengujian langsung (`make inject` menulis lalu mengganti nama berkas secara atomik). Berkas skenario yang tidak valid ditolak, dan skenario lama tetap berlaku. Setiap injeksi punya *seed* sendiri sehingga sesi dapat diulang persis dengan `--replay`.
- **Konsekuensi.** Waktu kejadian tetap di dalam baris, sedangkan waktu kirim ada di amplop JSON. Pesan terlambat (C09) ditahan di *heap* berdasarkan waktu data.

## ADR-03 Broker: NATS JetStream

- **Konteks.** Pipeline membutuhkan urutan per sensor, DLQ dengan alasan, tidak ada data hilang saat lonjakan (C10), dan deduplikasi saat pesan dikirim ulang.
- **Keputusan.** Kami memakai tiga *stream*: `RAW`, `CLEAN`, dan `DLQ`. Penyimpanannya berbasis berkas dengan `discard: new`. Deduplikasi memakai `Nats-Msg-Id` dengan jendela 120 detik. Subjek dipartisi menjadi 6 (`moteid % 6`). Setiap partisi memiliki satu *durable pull consumer* dengan `AckPolicy.ALL` dan `max_ack_pending` sama dengan ukuran *batch*. *Ack* dikirim hanya setelah data tersimpan. Pemilik baru sebuah partisi lebih dulu mengembalikan *consumer* ke titik *ack* terakhir (`$JS.API.CONSUMER.RESET`, NATS 2.14+), dan proses berhenti bila koneksi NATS putus.
- **Alternatif.** Kafka (berat: KRaft dan JVM), Redpanda (lisensi BSL), RabbitMQ Streams.
- **Alasan.** Satu *binary* kecil sudah menyediakan persistensi, *replay*, deduplikasi, dan metrik *lag*. Tanpa *reset* tersebut, `AckAll` menghilangkan data: uji *end-to-end* yang mematikan *pod* di tengah *batch* kehilangan 254 dari 27.037 pesan karena *ack* untuk pesan yang lebih baru ikut menutup *batch* yang belum tersimpan. Setelah *reset*, pesan dikirim ulang berurutan sehingga urutan per sensor tetap terjaga.
- **Konsekuensi.** Paralelisme dibatasi 6 partisi (lihat ADR-15). `fetch()` di nats-py hanya mengembalikan pesan yang sudah tersedia. Pada aliran yang pelan, setiap *batch* hanya berisi beberapa pesan dan menghasilkan berkas Parquet yang sangat kecil. Karena itu *consumer* terus menarik pesan sampai *batch* penuh (500) atau waktu tunggu `ingest_linger` (2 detik, sekitar 2 menit data) habis.

## ADR-04 Penyimpanan mentah: Parquet di SeaweedFS (S3)

- **Konteks.** Data mentah harus disimpan apa adanya dan dipartisi berdasarkan waktu. MLflow juga butuh *artifact store*.
- **Keputusan.** *Validator* menulis setiap *batch* `RAW` sebagai Parquet dengan perintah `COPY` DuckDB lewat ekstensi `httpfs`, berpartisi Hive `event_date/event_hour`, ke `s3://raw/intel-lab` di SeaweedFS. Nama berkas diambil dari nomor urut *stream*.
- **Alternatif.** MinIO (lisensi AGPL dan mode komunitas yang dibatasi), volume berkas biasa (bukan *object store*), Iceberg (katalog tambahan).
- **Alasan.** S3 adalah antarmuka standar. Nama berkas dari nomor urut membuat *batch* yang dikirim ulang menimpa berkasnya sendiri, bukan menggandakan isinya.
- **Konsekuensi.** Versi data untuk pelatihan dicatat sebagai *hash* SHA-256 di parameter MLflow, bukan dengan *table format*. SDK AWS versi baru (boto3 di MLflow *server*) mengirim *checksum* sebagai *trailer* `aws-chunked`, dan SeaweedFS 3.80 menyimpan *trailer* itu sebagai isi berkas sehingga artefak rusak. `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` dan `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` di `k8s/config.env` mematikan perilaku tersebut.

## ADR-05 Kontrak data dan *quality gate*

- **Konteks.** Spesifikasi meminta validasi kontrak saat *ingest*, DLQ dengan alasan, dan minimal 8 aturan kualitas dengan keputusan *pass*, *quarantine*, atau *drop*.
- **Keputusan.** `contract.py` menetapkan kontrak (jumlah kolom, tipe, periode, dan rentang perangkat keras) yang dicek di `parse_line` saat *ingest*. Pelanggaran dikirim ke DLQ dengan alasan `R#:detail`. Sebelas aturan berurutan dicatat sebagai tabel `Rule`, dan aturan pertama yang gagal menentukan keputusan. Aturan statistik (R5–R11) dijalankan *flow* terjadwal dengan konteks satu jam sebelumnya.
- **Alternatif.** Great Expectations atau Pandera (konsep dan dependensi tambahan untuk 11 aturan).
- **Alasan.** Aturannya sederhana dan perlu dibaca penguji. Kontrak memakai rentang perangkat keras, bukan rentang wajar, agar pembacaan saat baterai sekarat (kerusakan alami) tetap sampai ke model. Pembacaan semacam itu dikarantina oleh R5/R7.
- **Konsekuensi.** Data yang dikarantina tetap dinilai model, tetapi tidak pernah dipakai untuk pelatihan. Ambang aturan diubah melalui *review* kode, bukan konfigurasi.

## ADR-06 Penyimpanan bersih dan fitur: PostgreSQL 18

- **Konteks.** Pipeline membutuhkan penyimpanan bacaan, fitur, prediksi, *alert*, dan *truth log* yang idempoten. MLflow dan Prefect juga membutuhkan basis data metadata.
- **Keputusan.** Kami memakai satu StatefulSet PostgreSQL dengan tiga basis data: `labsense`, `mlflow`, dan `prefect`. Idempotensi diperoleh dari kunci primer dan `INSERT ... ON CONFLICT`.
- **Alternatif.** TimescaleDB (sebagian fiturnya berlisensi TSL), DuckDB (tidak mendukung banyak penulis bersamaan), atau Feast sebagai *feature store*.
- **Alasan.** Deduplikasi C08 dan *rerun* C11 cukup ditangani kunci primer, tanpa kode deduplikasi buatan sendiri. Tabel `alerts` sekaligus berfungsi sebagai *outbox*. Komputasi analitik *batch* (*quality gate*, agregasi fitur, dan pembacaan *split* pelatihan) dijalankan di DuckDB dengan array NumPy, tanpa pandas maupun PyArrow, agar data tidak perlu dimuat sebagai objek Python.
- **Konsekuensi.** Fitur disimpan sebagai `jsonb` per (mote, jendela). Kolom fitur dapat ditambah tanpa migrasi, tetapi kueri analitik menjadi lebih lambat.

## ADR-07 Fitur: satu definisi untuk pelatihan dan *serving*

- **Konteks.** Spesifikasinya: jendela 5 menit, minimal 4 fitur termasuk `temp_diff_nb`, definisi yang sama untuk pelatihan dan *serving*, dan *point-in-time correct*.
- **Keputusan.** `features.build()` adalah satu-satunya definisi fitur. Fitur dihitung dengan kueri SQL di DuckDB, dengan masukan dan keluaran berupa array kolom NumPy (`fetchnumpy()`). Fiturnya: `temp_mean`, `temp_std`, `temp_range`, `hum_mean`, `volt_mean`, `n_readings`, `temp_delta`, `temp_diff_nb`, dan `hum_diff_nb`. `temp_diff_nb` adalah selisih terhadap median K = 5 tetangga terdekat yang melapor pada jendela yang sama. Model hanya memakai fitur relatif dan perilaku sensor, tanpa level absolut.
- **Alternatif.** Rata-rata berbobot jarak (satu tetangga rusak dapat menyeret nilai), atau rata-rata seluruh ruangan.
- **Alasan.** Median mengabaikan satu tetangga rusak. Tetangga yang diam dilewati sehingga C06 tidak memicu *alert*. Tanpa level absolut, ruangan yang menghangat (C05) tidak terlihat sebagai kerusakan. `build()` hanya membaca data yang diberikan. Pelatihan ulang memfilter bacaan dengan `ingested_at <= as_of` dan mencatat `as_of` di MLflow.
- **Konsekuensi.** Pembacaan terlambat (C09) memperbarui jendela miliknya saat *flow* berikutnya berjalan. *Serving* menunggu *watermark* (`lateness`) sebelum menilai sebuah jendela.
- **Tetangga harus masuk akal.** Tetangga dipakai bila rata-rata suhunya berada dalam rentang R5 (−10 sampai 60 °C) dan selisihnya dari median ruangan pada jendela yang sama paling banyak 15 °C. Pada uji pertama, tiga dari lima tetangga *mote* 14 membaca sekitar 120 °C karena baterainya habis sehingga median tetangga ikut naik dan *mote* 14 yang sehat menerima *alert*. Pada uji C05 berikutnya, kenaikan 5 °C mendorong sensor rusak melewati batas tetap 60 °C sehingga susunan tetangga berubah. Batas relatif tidak berubah ketika seluruh ruangan menghangat; 99,99% jendela sensor sehat berada dalam 12,6 °C dari median ruangan. Tegangan tidak dipakai sebagai filter karena pada 22 Maret 96% jendela berada di bawah 2,4 V.

## ADR-08 Orkestrasi: Prefect 3

- **Konteks.** Urutannya *quality* → fitur → *drift* → *retrain*/*gate*. Setiap langkah harus idempoten, kegagalan harus memicu notifikasi, dan waktu data berjalan 60× lebih cepat daripada waktu dinding.
- **Keputusan.** Satu *flow* `pipeline` dijalankan dengan `flow.serve(interval=...)`. Rentang waktu data `[start, end)` menjadi parameter: dari *watermark* `processed_until` pada jadwal, atau diisi manual untuk *backfill*. Setiap *task* punya `retries=2`. *Hook* `on_failure` mengirim notifikasi ke *webhook*. Parameter `fail_step` dipakai untuk C11.
- **Alternatif.** Airflow (berat, dan model *logical date*-nya berbasis waktu dinding), Dagster (lebih banyak konsep), Temporal (mesin *durable execution* tanpa antarmuka *data run*).
- **Alasan.** Rentang waktu data sebagai parameter cocok dengan aliran yang dipercepat. Percabangan *drift* → *retrain* cukup berupa `if` biasa. Prefect hanya butuh dua *pod*.
- **Konsekuensi.** *Watermark* disimpan di tabel `pipeline_state` dan hanya bergerak maju. Pelatihan ulang dibatasi `retrain_cooldown` dalam waktu data. `flow.serve` memakai `global_limit=1`: tanpa batas ini, tiga *run* yang tertunda berjalan bersamaan, masing-masing melatih ulang model, dan *pod* kehabisan memori. `pause_on_shutdown=False` dipakai karena *rolling restart* menghentikan *pod* lama setelah *pod* baru aktif; nilai bawaannya menjeda *deployment* sehingga jadwal berhenti.
- **Paket Prefect, dipilih seperlunya.** Servis `pipeline` dan `chaos` hanya memasang `prefect-client`. Isinya `@flow`/`@task`, *Runner* untuk `flow.serve`, dan `run_deployment`, tanpa *server*, CLI, SQLAlchemy, Alembic, maupun asyncpg. Prefect *server* berjalan dari *image* resmi `prefecthq/prefect:3.9.6-python3.14` yang sudah membawa asyncpg untuk Postgres. Prefect menganjurkan versi klien sama dengan atau lebih tua dari *server* sehingga kedua paket itu membatasi `prefect-client` ke `>=3.9.6,<3.10`. CLI `prefect` hanya tersedia di *pod* *server*.

## ADR-09 Pelatihan dan *registry*: scikit-learn + MLflow

- **Konteks.** Spesifikasi meminta pelacakan, registrasi kandidat/produksi/arsip, dan F1 *canary* sebagai *gate*.
- **Keputusan.** Model berupa `HistGradientBoostingClassifier` dengan `moteid` kategorikal dan dukungan NaN bawaan. Model menerima matriks NumPy langsung dari DuckDB, dan *split* `.txt.gz` dibaca serta divalidasi kontraknya oleh `read_csv` DuckDB. Labelnya berasal dari kerusakan sintetis yang disuntikkan, yaitu *offset*, *spike*, dan *drift* dengan deviasi minimal 2 °C, ditambah kerusakan alami (`temp_mean` > 60 °C). Pergeseran global dan derau global disuntikkan sebagai contoh negatif. Ambang dipilih dari F1 maksimum pada *val*. Model lolos *gate* bila F1 *canary* ≥ max(0,6; F1 juara − 0,01). Registri memakai alias `production`/`candidate` dan *tag* `status`.
- **Alternatif.** Isolation Forest atau metode tanpa label lain (menandai setiap pola langka, termasuk perubahan seluruh ruangan), serta pembelajaran mendalam (berlebihan untuk 7 fitur).
- **Alasan.** Pembagian *split* berdasarkan waktu (train 28/2–9/3, val 10–13/3, canary 14–16/3, stream 17–23/3) mencegah kebocoran. *Seed* injeksi tetap sehingga setiap model dinilai pada *canary* yang identik.
- **Evaluasi lanjutan** (`uv run python scripts/evaluate.py`; lima *seed* injeksi, satu gangguan per uji, aturan *alert* produksi). Model ini mendeteksi offset 3–6 °C, lonjakan, dan *drift* pada 86–100% uji (rata-rata), dan hampir tidak memberi *alert* akibat derau, ruangan menghangat, atau sensor mati. Kelemahannya: offset 1–2 °C, sensor macet, dan sensor berderau hanya terdeteksi 14–24%. Tanpa injeksi, sensor yang dianggap sehat masih memicu sekitar 6 *alert* per hari di *canary* dan 20 di `stream`; datanya tidak berlabel sehingga belum diketahui berapa yang benar-benar palsu. Ambang dari F1 *val* juga tidak stabil (0,04–0,54 antar-*seed*). Injeksi latih yang lebih jarang dan fitur riwayat sudah dicoba dan tidak konsisten lebih baik.
- **Konsekuensi.** Versi lama tetap terdaftar dengan `status=archived`, jadi *rollback* cukup dengan memindahkan satu alias. MLflow 3.18 menyimpan model sklearn dalam format skops dan memuat format apa pun hanya bila `MLFLOW_ALLOW_MODEL_CODE_EXECUTION` mengizinkan sehingga variabel itu diset eksplisit di *pod* `serve` dan `scorer`. Format *registry* (alias, *tag* `status`, parameter `threshold`, artefak `feature_stats.json` dan `reference.json`) ditulis dan dibaca di satu modul, `registry` di pustaka bersama `common`.
- **Paket MLflow, dipilih seperlunya.**
  - *Klien* (servis yang memuat atau mendaftarkan model): `mlflow-skinny`. Isinya klien *tracking* dan *registry* serta *flavor* sklearn. *Flavor* sklearn membutuhkan pandas, scikit-learn, dan skops; ketiganya dikumpulkan di *extra* `registry` milik `common` sehingga hanya servis yang memuat model yang memasangnya. Kode aplikasi sendiri tidak memakai pandas. Klien tidak butuh boto3 karena artefak diunggah dan diunduh lewat *proxy* HTTP *server* (`mlflow-artifacts:/`), dan hanya *pod* MLflow yang memegang kredensial S3.
  - *Server*: *image* `labsense-mlflow` dari *dependency group* `mlflow-server` berisi `mlflow` lengkap (aplikasi *server*, SQLAlchemy dan Alembic untuk skemanya sendiri), `psycopg[binary]` untuk `postgresql+psycopg://`, dan `boto3` untuk `--artifacts-destination s3://`. *Image* resmi `mlflow:v3.18.0` tidak punya *driver* Postgres maupun boto3, sedangkan `-full` menambah *extra* Azure, GenAI, *gateway*, *auth*, MySQL, dan MSSQL yang tidak kita pakai.
  - *Server* berjalan dengan satu *worker* (bawaan 4) karena *registry* hanya menerima beberapa permintaan per menit. `--serve-artifacts` tidak ditulis karena sudah aktif secara bawaan.

## ADR-10 *Serving*, *scorer*, dan aturan *alert*

- **Konteks.** Layanan harus mengembalikan `fault_score` dan `is_fault`, mengekspos metrik, dan mengirim *alert* *webhook* dengan isi lengkap. Aturan *alert* harus memperhitungkan kompresi waktu.
- **Keputusan.** Ada dua proses terpisah. `serve` adalah API FastAPI tanpa *state* (`/predict`, `/healthz`, `/metrics`). `scorer` adalah *loop* yang menilai setiap jendela yang sudah tertutup, menyimpan prediksi, dan membuat *alert*. Keduanya memuat model lewat `registry.ProductionModel` dan memeriksa alias `production` setiap `model_poll` (10 detik) sehingga promosi dan *rollback* terbawa tanpa perintah *reload*. *Alert* dibuat setelah 3 jendela rusak berturut-turut, dengan *cooldown* 1 jam. Keduanya diukur dalam **waktu data** (`window_start`), bukan waktu dinding. Isi *alert*: `moteid`, lokasi, waktu, `fault_score`, fitur yang menyimpang (|z| ≥ 3 terhadap statistik pelatihan), dan versi model. *Alert* disimpan dulu ke tabel `alerts` lalu dikirim ulang sampai *webhook* menerimanya (*outbox*).
- **Alternatif.** Alertmanager dengan aturan PromQL berbasis waktu dinding (maknanya berubah bila percepatan berubah). Satu proses yang menggabungkan API dan *loop* (rancangan awal), yang membuat API tidak bisa diperbanyak replikanya. Endpoint `/reload` yang dipanggil *flow* setelah promosi, yang membuat *gate* harus tahu siapa saja pemakai model.
- **Alasan.** Aturan berbasis waktu data tetap bermakna sama pada kecepatan 60× maupun 600× (C10). *Outbox* mencegah *alert* hilang saat *webhook* mati.
- **Konsekuensi.** API diperbanyak oleh *autoscaler* (1–4 replika). `scorer` dapat dijalankan dengan beberapa replika; setiap replika hanya menilai dan membuat *alert* untuk partisinya (ADR-15). Model baru terpakai paling lambat `model_poll` setelah promosi, yaitu ±10 menit waktu data pada kecepatan 60×.

## ADR-11 Deteksi *drift* dan putaran pelatihan ulang

- **Konteks.** *Drift* harus memicu pelatihan ulang, promosi hanya boleh lewat *gate*, dan model lama harus disimpan untuk *rollback*.
- **Keputusan.** Fitur 24 jam terakhir (waktu data) dibandingkan dengan sampel referensi model produksi (`reference.json` di MLflow) per fitur. Sebuah fitur dianggap *drift* bila PSI > 0,2 **dan** statistik KS > 0,1. Hasilnya disimpan ke `drift_reports`. Bila ada *drift*, model dilatih ulang dengan data 3 hari terakhir yang lolos *quality gate*, tanpa jendela yang ditandai rusak, lalu dinilai *gate*.
- **Alternatif.** Evidently atau NannyML (dependensi besar untuk dua statistik), atau hanya KS (terlalu sensitif pada sampel besar).
- **Alasan.** PSI mengukur besar pergeseran, sedangkan KS memastikan pergeseran itu tidak kebetulan. Fitur absolut (`temp_mean`) ikut dipantau sehingga C05 terdeteksi sebagai *drift* walaupun model tidak menganggapnya kerusakan.
- **Konsekuensi.** Pelatihan ulang dibatasi `retrain_cooldown`. Ambang PSI/KS dapat dikonfigurasi lewat `k8s/config.env`.

## ADR-12 *Monitoring*: Prometheus + Grafana

- **Konteks.** Pipeline harus mengekspos metrik dan dapat diamati selama demo dan pengujian chaos.
- **Keputusan.** Prometheus mengambil metrik dari `ingest` (pesan, DLQ per alasan, *lag*), `scorer` (jendela dinilai, kerusakan per *mote*, *alert*, durasi penilaian, versi model, *watermark*), `serve` (latensi `/predict`, versi model), dan prometheus-nats-exporter. Grafana disiapkan lewat berkas *provisioning*: sumber data Prometheus dan PostgreSQL serta dasbor LabSense.
- **Alternatif.** Stack Grafana LGTM lengkap (berlebihan), atau dasbor buatan sendiri.
- **Alasan.** Kedua alat itu standar industri dan dapat dikonfigurasi deklaratif.
- **Konsekuensi.** Data Prometheus disimpan di `emptyDir` sehingga hilang bila *pod* dijalankan ulang, keterbatasan yang disengaja.

## ADR-13 CI: GitLab CI

- **Konteks.** Repositori dikumpulkan di grup GitLab.
- **Keputusan.** *Pipeline* punya dua tahap. Tahap `check` menjalankan `lint` (`ruff format --check`, `ruff check`, `ty check`) dan `test` (`pytest`), keduanya setelah `uv sync --locked`. Tahap `build` membangun satu *image* per servis lewat *matrix*, ditambah *image* MLflow, dengan Docker-in-Docker, lalu mendorongnya ke *registry* proyek pada cabang utama.
- **Alternatif.** GitHub Actions (tidak berjalan di GitLab tempat repositori dikumpulkan), atau menjalankan `make lint` dan `make test` secara manual (mudah terlewat).
- **Alasan.** `--locked` memastikan `uv.lock` selaras dengan semua `pyproject.toml` di *workspace*, dan *image* yang dibangun CI sama dengan yang dipakai `make up`. *Matrix* membangun *image* secara paralel dan menunjukkan servis mana yang gagal.
- **Konsekuensi.** Uji yang membutuhkan infrastruktur (NATS, Postgres, MLflow) tidak dijalankan di CI, melainkan lewat `make check` di klaster.

## ADR-14 Pengemasan: *uv workspace* dan satu *image* per servis

- **Konteks.** Proses aplikasi berbeda jauh kebutuhannya: `webhook` cukup FastAPI dan psycopg, sedangkan `training` membutuhkan scikit-learn, DuckDB, dan MLflow. Semua proses tetap harus memakai versi pustaka yang sama.
- **Keputusan.** Kode disusun sebagai *uv workspace* dengan satu `uv.lock`. Pustaka bersama `common` (kontrak, fitur, konfigurasi, format *registry*, *sharding*, aturan *alert*) dipakai oleh delapan paket servis: `streamer`, `ingest`, `pipeline`, `training`, `scorer`, `serving`, `webhook`, dan `chaos`. Setiap servis mencantumkan hanya dependensi yang diimpornya dan dibangun menjadi *image* sendiri dengan `uv sync --package <servis> --frozen`. Servis tidak mengimpor servis lain, kecuali `pipeline` yang memanggil `training.retrain`. Server MLflow memakai *image* terpisah dari *dependency group* `mlflow-server`.
- **Alternatif.** Satu *image* untuk semua proses (lebih sedikit *image*, tetapi setiap *pod* membawa seluruh pustaka ML), atau dua *image* (ringan dan ML) dengan *dependency group* uv.
- **Alasan.** *Image* kecil lebih cepat diimpor dan ditarik *node* baru, dan batas dependensi per servis terlihat jelas di `pyproject.toml`-nya. Satu *lockfile* menjamin semua *image* memakai versi pustaka yang sama sehingga fitur yang dihitung saat pelatihan dan saat *serving* tetap identik (ADR-07).
- **Konsekuensi.** Ada sembilan *image* yang dibangun dan diimpor ke klaster, dan *layer* dasar Python yang sama hanya disimpan sekali per *node*. Perubahan pada `common` membangun ulang semua *image* yang memakainya. CI membangun *image* lewat *matrix* per servis (ADR-13).

## ADR-15 Penskalaan: partisi per sensor dan kunci kepemilikan

- **Konteks.** Spesifikasi mensyaratkan urutan per sensor. Pada Kubernetes, jumlah replika dapat berubah kapan saja, dan dua *pod* dapat hidup bersamaan saat *rolling update*.
- **Keputusan.** `validator`, `loader`, dan `scorer` berbentuk *StatefulSet*. Replika ke-*i* memiliki partisi *i*, *i*+*n*, dan seterusnya. Sebelum bekerja, replika mengambil *advisory lock* sesi PostgreSQL untuk setiap partisinya. `serve` diskalakan oleh *HorizontalPodAutoscaler*, `webhook` menyimpan penerimaan di PostgreSQL, dan `streamer` memakai kunci yang sama agar replika kedua hanya menunggu.
- **Alternatif.** *Competing consumers* dengan `AckExplicit` (urutan per sensor hilang). Pemilihan *leader* lewat *Lease* Kubernetes (butuh klien dan hak akses tambahan). Kafka dengan *consumer group* (lihat ADR-03).
- **Alasan.** Partisi mempertahankan urutan. Kunci dilepas otomatis saat koneksi putus sehingga *pod* pengganti langsung mengambil alih tanpa dua pemilik sekaligus.
- **Konsekuensi.** Paralelisme paling banyak 6. Mengubah jumlah replika menggulirkan ulang *StatefulSet*. PostgreSQL, NATS, SeaweedFS, dan server Prefect masih satu *instance*: klaster ini hanya satu *node* dengan memori terbatas sehingga replika tambahan tidak melindungi dari kegagalan *node*. Pada klaster beberapa *node*, jalur peningkatannya adalah CloudNativePG, JetStream R3, dan replikasi SeaweedFS.

- **Ukuran sumber daya.** *Requests* dan *limits* diambil dari puncak memori yang diukur di bawah beban C05 dan C10. CPU hanya diberi *request* agar tidak di-*throttle*. Pelatihan memuncak sekitar 1,2 GiB sehingga Job `init` dan *pod* `flows` diberi batas 2 GiB. Server MLflow turun dari sekitar 2,2 GiB menjadi 0,5 GiB setelah *worker* tugas GenAI yang tidak dipakai dimatikan.

## ADR-16 *Infrastructure as code*: Terraform

- **Konteks.** Pembuatan klaster, *image*, dan manifes harus dapat diulang, dan jumlah replika harus dinyatakan secara deklaratif.
- **Keputusan.** `infra/cluster` membuat klaster k3d dan mengimpor *image*. `infra/app` menerapkan `k8s/` lewat *provider* `kbst/kustomization`, dengan variabel jumlah replika. Dipisah dua karena *provider* membutuhkan *kubeconfig* yang baru ada setelah klaster dibuat.
- **Alternatif.** `kubectl apply -k` lewat `make` saja. *Provider* `hashicorp/kubernetes` (manifes harus ditulis ulang). Helm.
- **Alasan.** `k8s/` tetap satu-satunya sumber manifes, dan setiap objek tercatat di *state* sehingga perubahan terlihat di `terraform plan`. Karena *tag image* tetap, `infra/app` menempelkan *hash* kode sebagai anotasi agar *pod* digulirkan ulang setelah kode berubah.
- **Konsekuensi.** Terraform berlisensi BSL, sebuah pengecualian dari aturan *open source* proyek. Berkas HCL hanya memakai fitur yang juga ada di OpenTofu. *Provider* `kbst` adalah pihak ketiga dan versinya dikunci. k3d tidak memiliki *provider* resmi sehingga dijalankan lewat `local-exec`. *Provider* menghapus Job tanpa *pod*-nya sehingga `make deploy` lebih dulu menghapus Job `init` yang belum selesai. *State* lokal berisi nilai *Secret* dan tidak di-*commit*.
