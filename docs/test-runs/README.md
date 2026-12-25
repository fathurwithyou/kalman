# Hasil uji LabSense

Semua uji dijalankan di klaster k3d lokal dengan `make up`, lalu dinilai dengan `make check`. Semua kasus **PASS**.

| Uji | Sesi | Berkas | Hasil |
|---|---|---|---|
| *Baseline*, C01–C09 | `a641a950` (*seed* 2146594210) | `check-a641a950.md` | PASS, 166.842 pesan terkirim dan semuanya ada di arsip |
| C02 | `4bdd5f97` (*seed* 573) | `check-4bdd5f97-C02.md`, `c02-4bdd5f97.log` | PASS, *alert* pertama untuk *mote* 48 pada jendela 18.05 |
| C05 (dipakai di laporan) | `2a2b6661` (*seed* 667096892) | `check-2a2b6661-C05.md` | PASS, skenario terpasang 1 hari data, 3 kandidat tidak dipromosikan, 7 *alert* tanpa satu pun disebabkan injeksi |
| C10 | `a641a950` | `check-a641a950-C10.md` | PASS, *lag* kembali 0 setelah lonjakan laju kirim |
| C11 | — | `check-c11.md` | PASS, *run* gagal mengirim notifikasi, *run* ulang selesai |
| Ketahanan | `88235538` (*seed* 5) | `resilience-88235538-baseline.md`, `resilience-88235538-criteria.txt` | PASS, 33.434 pesan, 0 hilang, 0 tidak urut, 0 *alert* ganda, 1 sesi, `terraform plan` tanpa perbedaan |
| *Autoscaling* API | — | `hpa-load.txt`, `hpa-replicas.txt` | PASS, 1 → 4 replika, 5.612 permintaan dengan status 200 |
| Memori | — | `pod-memory-peak.txt`, `pod-memory.txt`, `top-samples.txt` | Tidak ada *pod* yang OOMKilled |
| Log lengkap | — | `run-log.txt` | Urutan waktu semua langkah uji |

C02 juga tercatat PASS di sesi `a641a950`, tetapi tanpa *alert* (`first_alert=None`). Pada jam itu, *mote* 48 hampir tidak mengirim data. Karena itu, C02 diuji ulang di sesi `4bdd5f97`, yaitu saat *mote* 48 mengirim data secara normal.

Uji ketahanan memberi empat gangguan selama aliran berjalan. Replika kedua *streamer* dinyalakan selama 20 detik. *Pod* *validator* dan *loader* dimatikan paksa 12 kali. NATS dimulai ulang. Jumlah replika diubah lewat Terraform dari 1 menjadi 2, lalu 3, lalu kembali 1.

Uji *autoscaling* memakai 16 klien bersamaan selama 3 menit, dengan 50 jendela per permintaan.

## Waktu uji

Semua uji di atas, kecuali sesi `2a2b6661`, dijalankan berurutan pada 24 Desember 2026, mulai pukul 13.29 sampai 15.07 WIB. Totalnya sekitar 1 jam 38 menit. *Streamer* memutar data 60 kali lebih cepat, jadi 1 menit waktu nyata sama dengan 1 jam data.

| Tahap | Waktu (WIB) | Durasi | Cakupan data |
|---|---|---|---|
| Klaster dikosongkan dan dinyalakan ulang | 13.29–13.32 | 3 menit | — |
| Sesi utama (*baseline*, C01–C10) | 13.33–14.31 | 58 menit | ±56 jam data, 18–20 Maret 2004 |
| Penilaian sesi utama dan C11 | 14.31–14.32 | 1 menit | — |
| Uji ketahanan | 14.32–14.47 | 15 menit | 33.434 pesan |
| Uji *autoscaling* API | 14.47–14.51 | 4 menit | 5.612 permintaan |
| Uji ulang C02 | 15.02–15.07 | 5 menit | ±3 jam data, 21 Maret 2004 |

Log waktu setiap langkah (kapan kasus disuntik dan dicabut, *pod* dimatikan, replika diubah, dan pemakaian CPU saat uji beban) ada di `run-log.txt` dan `c02-4bdd5f97.log`. Waktu di log memakai UTC (WIB dikurangi 7 jam).

Sesi `2a2b6661` dijalankan pada 25 Desember 2026 di *cluster* yang baru dinyalakan. C05 dipasang pukul 19.47 WIB, dicabut pukul 20.12, lalu dinilai pukul 20.15.

Penjelasan lengkap ada di laporan, pada bagian hasil uji.
