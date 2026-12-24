# Laporan Tugas Besar 2 X-Ops — LabSense

> Bagian bertanda **[isi setelah run]** diisi dari keluaran `make check` dan tangkapan layar Grafana/MLflow setelah klaster dijalankan. Bagian lain menjelaskan rancangan yang sudah diimplementasikan.

## 1. Ringkasan

LabSense mendeteksi sensor rusak pada 54 *mote* Intel Berkeley Lab. Aliran data diputar ulang 60× lebih cepat daripada waktu nyata dan melewati beberapa tahap:

1. kontrak data;
2. *quality gate*;
3. fitur jendela 5 menit;
4. model yang dipromosikan melalui *gate* F1 *canary*;
5. *scorer* dengan *alert* *webhook* dan API *serving*.

Deteksi *drift* (PSI + KS) memicu pelatihan ulang yang juga harus lolos *gate*.

## 2. Arsitektur

```mermaid
flowchart LR
  S[streamer<br/>replay + injeksi] -->|sensors.raw.*| RAW[(JetStream RAW)]
  RAW --> V[validator]
  V -->|Parquet hive| S3[(SeaweedFS S3)]
  V -->|valid| CLEAN[(CLEAN)]
  V -->|invalid + alasan| DLQ[(DLQ)]
  CLEAN --> L[loader] --> PG[(PostgreSQL)]
  DLQ --> L
  PG --> F[Prefect pipeline<br/>quality → fitur → drift → retrain/gate]
  F <--> ML[(MLflow registry)]
  PG --> SC[scorer<br/>skor + aturan alert] --> WH[webhook]
  ML --> SC
  ML --> API[serve<br/>API /predict]
  F -. on_failure .-> WH
  SC & API & V & L & NATS[nats-exporter] --> P[Prometheus] --> G[Grafana]
```

Pilihan tiap komponen dan alasannya ada di [adr.md](adr.md).

## 3. Data dan pembagian

| *Split* | Rentang (2004) | Baris | Kegunaan |
|---|---|---|---|
| train | 28/2 – 9/3 | 1.032.096 | pelatihan |
| val | 10/3 – 13/3 | 272.345 | pemilihan ambang |
| canary | 14/3 – 16/3 | 179.694 | *gate* promosi |
| stream | 17/3 – 23/3 | 499.053 | diputar ulang oleh *streamer* |

Data dibagi berdasarkan waktu agar tidak ada kebocoran informasi dari masa depan. Setiap berkas dicatat *hash* SHA-256-nya di `data/splits/manifest.json`.

## 4. Kontrak data dan *quality gate*

| Aturan | Keputusan | Kondisi |
|---|---|---|
| R1 | *drop* (DLQ) | jumlah kolom salah atau kolom wajib kosong |
| R2 | *drop* (DLQ) | `moteid` di luar 1–54 |
| R3 | *drop* (DLQ) | stempel waktu tidak valid atau di luar periode |
| R4 | *drop* (DLQ) | nilai bukan angka atau di luar rentang perangkat keras |
| R8 | *drop* | *epoch* ganda untuk *mote* yang sama |
| R5 | *quarantine* | suhu di luar [−10, 60] °C |
| R6 | *quarantine* | kelembapan di luar [0, 100] % |
| R7 | *quarantine* | tegangan < 2,4 V (baterai sekarat) |
| R9 | *quarantine* | nilai suhu macet ≥ 30 menit |
| R10 | *quarantine* | kelengkapan per jam < 20 % |
| R11 | *quarantine* | lonjakan > 10 °C dalam 2 menit |

**[isi setelah run]** Sebaran keputusan pada *baseline*: panel "Quality gate decisions" di Grafana.

## 5. Fitur

Fitur dihitung per *mote* per jendela 5 menit: `temp_mean`, `temp_std`, `temp_range`, `hum_mean`, `volt_mean`, `n_readings`, `temp_delta`, `temp_diff_nb`, dan `hum_diff_nb`. Nilai `*_diff_nb` adalah selisih terhadap median 5 tetangga terdekat yang melapor pada jendela yang sama.

Pelatihan, *flow*, dan *serving* memanggil fungsi yang sama, `features.build()`. Uji *point-in-time* ada di `tests/test_features.py`.

## 6. Model, label, dan *gate*

- Model: `HistGradientBoostingClassifier` dengan input `moteid` (kategorikal) dan fitur relatif.
- Label positif: kerusakan sintetis (*offset*, *spike*, *drift*) dengan deviasi minimal 2 °C, serta kerusakan alami (`temp_mean` > 60 °C).
- Label negatif tambahan: pergeseran dan derau global, agar perubahan ruangan tidak dianggap kerusakan.
- Ambang: F1 maksimum pada *val*.
- *Gate*: F1 *canary* ≥ max(0,6; F1 juara − 0,01).

**[isi setelah run]** F1 *val*, F1/*precision*/*recall* *canary*, dan versi model dari MLflow.

## 7. *Serving* dan aturan *alert*

Penilaian dipisah menjadi dua proses. `scorer` menilai setiap jendela yang sudah tertutup dan membuat *alert*. `serve` adalah API `/predict` tanpa *state* untuk permintaan langsung.

*Alert* dikirim setelah 3 jendela rusak berturut-turut dengan *cooldown* 1 jam. Keduanya diukur dalam waktu data, sehingga aturan ini bermakna sama pada kecepatan putar berapa pun. Sebuah jendela baru dinilai setelah *watermark* (kejadian terbaru − 10 menit) melewatinya. Contoh isi *alert*:

```json
{"moteid": 12, "location": {"x": 12.5, "y": 2.0}, "window_start": "...", "window_end": "...",
 "fault_score": 0.97, "deviating_features": {"temp_diff_nb": {"value": 4.1, "z": 9.3}}, "model_version": "1"}
```

**[isi setelah run]** Ganti dengan contoh nyata dari `webhook.localhost:8080/received?kind=alert`.

## 8. Putaran *drift*

Setiap *flow* menghitung PSI dan KS per fitur selama 24 jam data terakhir terhadap sampel referensi model produksi. Bila terdeteksi *drift*, model dilatih ulang, dinilai *gate*, lalu dipromosikan. API dan *scorer* memuat model baru saat memeriksa alias `production` berikutnya. Bila gagal *gate*, model diarsipkan. Versi lama tetap ada di *registry* untuk *rollback*.

**[isi setelah run]** Tabel `drift_reports` saat C05 dan riwayat versi di MLflow.

## 9. Pengujian

### 9.1 *Baseline*

`make stream` (tanpa skenario), lalu `make check SESSION=<id>`. Kriteria lulus:

- setiap pesan terkirim ada di arsip mentah;
- *lag* *consumer* = 0;
- setiap jendela yang punya bacaan juga punya fitur;
- model tersaji.

**[isi setelah run]**

### 9.2 Chaos

| Kasus | Cara | Kriteria lulus | Hasil |
|---|---|---|---|
| C01 *offset* +4 °C *mote* 12 (injeksi wajib) | `make inject CASE=C01` | *alert* pada *mote* 12 dalam 3 jendela; tidak ada *alert* di *mote* lain | **[isi]** |
| C05 seluruh ruangan +5 °C (injeksi wajib) | `make inject CASE=C05` | *drift* terdeteksi; *retrain* dan *gate* berjalan; nol *alert* | **[isi]** |
| C02 *spike* *mote* 20 | `make inject CASE=C02` | *alert* hanya bila *spike* berulang; *precision* dilaporkan | **[isi]** |
| C06 *mote* 21, 22 diam | `make inject CASE=C06` | tidak ada *alert* pada tetangganya | **[isi]** |
| C07 5 % pesan rusak | `make inject CASE=C07` | jumlah di DLQ = jumlah di *truth log*, masing-masing dengan alasan | **[isi]** |
| C08 2000 pesan ganda | `make inject CASE=C08` | tidak ada duplikat di `readings` | **[isi]** |
| C09 20 % pesan terlambat ≤ 8 menit | `make inject CASE=C09` | fitur tersimpan = fitur yang dihitung ulang dari data lengkap | **[isi]** |
| C10 lonjakan 10× | `make inject CASE=C10` | *lag* kembali ke 0; tidak ada pesan hilang | **[isi]** |
| C11 *task* gagal | `make c11` | *webhook* menerima notifikasi; *rerun* menghasilkan jumlah baris yang sama | **[isi]** |

Tabel hasil ditempel langsung dari keluaran `make check`.

## 10. Keterbatasan dan jalur peningkatan

- Satu *worker* per *consumer* demi urutan per sensor. Peningkatan: partisi subjek per kelompok *mote*.
- *Scorer* satu replika karena ia satu-satunya penulis prediksi dan *alert*. Peningkatan: bagi *scorer* per kelompok `moteid`. API `serve` sudah tanpa *state* dan bisa diperbanyak replikanya.
- Data Prometheus di `emptyDir`. Peningkatan: volume persisten.
- Label berasal dari injeksi sintetis, sehingga kerusakan alami yang jenisnya berbeda mungkin terlewat.

## 11. Pembagian kerja

| Anggota (NIM) | Tanggung jawab |
|---|---|
| **[isi]** | DataOps: *streamer*, *ingest*, kontrak, *quality gate* |
| **[isi]** | ML: fitur, label, pelatihan, *drift* |
| **[isi]** | Platform: k3d, manifes, *serving*, *monitoring*, CI |
