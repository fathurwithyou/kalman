# Naskah Video Demo LabSense (±8 menit)

Jalankan `make up` sebelum merekam (±10 menit, tidak perlu direkam). Buka tab browser untuk Grafana, MLflow, Prefect, dan `webhook.localhost:8080/received`.

| Menit | Tampilkan | Perintah / halaman | Yang diucapkan |
|---|---|---|---|
| 0:00 | Diagram arsitektur (Gambar 1 laporan) | `docs/report/main.pdf` | Alur dari *streamer* sampai *alert*; semua berjalan di k3d. |
| 0:45 | Klaster berjalan | `kubectl -n labsense get pods` | Delapan proses aplikasi dan tujuh layanan pendukung. |
| 1:15 | Mulai sesi | `make stream` | Titik awal acak, *seed* tercatat, kecepatan 60×. |
| 1:45 | Data masuk | Grafana, dasbor LabSense | Laju pesan, *lag consumer*, DLQ per alasan. |
| 2:30 | Model *production* | MLflow → Models → `labsense-fault` | Alias `production`, tag `status` dan `gate`, F1 *canary* 0,803. |
| 3:00 | *Flow* terjadwal | Prefect → Runs | *Quality gate* → fitur → *drift* → *retrain*/*gate* setiap 1 menit. |
| 3:30 | Injeksi C01 | `make inject CASE=C01` | +4 °C pada *mote* 29, dimuat ulang tanpa *restart*. |
| 4:30 | *Alert* C01 | `webhook.localhost:8080/received?kind=alert` | *Alert mote* 29 dalam 3 jendela, beserta `temp_diff_nb` ≈ 4 °C. |
| 5:00 | Cabut skenario | `make clear` | — |
| 5:15 | Injeksi C05 | `make inject CASE=C05` | Seluruh ruangan +5 °C: *drift* terdeteksi, tetapi tidak ada *alert* akibat injeksi. |
| 6:00 | *Gate* menolak kandidat | MLflow → versi baru `status=archived` | Model baru tidak dipromosikan karena F1-nya lebih rendah; *rollback* cukup pindah alias. |
| 6:30 | Kegagalan *flow* | `make c11` | Notifikasi masuk ke *webhook*; *run* ulang tidak mengubah jumlah baris fitur. |
| 7:15 | Penilaian otomatis | `make check SESSION=<id>` | Tabel lulus/gagal *baseline* dan semua kasus dari *truth log*. |
| 7:45 | Penutup | Tabel 7 laporan | Ringkas hasil dan keterbatasan. |

Catatan: C05 berlangsung 24 jam data (±25 menit nyata). Untuk video, cukup tampilkan saat injeksi dimulai lalu panel *drift* di Grafana setelah beberapa menit. Hasil lengkapnya ada di Tabel 7 laporan.

## Menjalankan *flow* secara manual

*Image* servis `pipeline` hanya memuat `prefect-client`, jadi perintah Prefect dijalankan dari *pod* server `prefect`. Setiap *run* memproses rentang waktu data `[start, end)`, dan setiap langkahnya melakukan *upsert* sehingga *run* ulang pada rentang yang sama menghasilkan baris yang sama.

*Backfill* satu hari waktu data:

```bash
kubectl -n labsense exec deploy/prefect -- prefect deployment run pipeline/pipeline \
    -p start=2004-03-17T00:00 -p end=2004-03-18T00:00
```

Kegagalan paksa untuk C11. Biasanya cukup memakai `make c11`, yang juga menjalankan ulang *flow* dan menilai hasilnya.

```bash
kubectl -n labsense exec deploy/prefect -- prefect deployment run pipeline/pipeline -p fail_step=build_features
```
