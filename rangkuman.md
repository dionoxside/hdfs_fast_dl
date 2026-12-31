# Rangkuman hdfs_fast_dl

Ekstensi Python ini memakai Rust, PyO3, dan Tokio untuk memindahkan file antara WebHDFS, komputer lokal, dan API HTTP. Target utamanya CPython 3.7 di Linux x86_64. Operasi HDFS membutuhkan tiket Kerberos dan pustaka GSS-API di mesin tujuan.

## Fungsi Python

| Fungsi | Hasil |
| --- | --- |
| `list_files` | Daftar path, nama file, dan ukuran dalam byte. Mendukung filter akhiran dan pemindaian subdirektori. |
| `download_and_zip` | Satu ZIP dari beberapa file HDFS. Nilai kembalian menghitung byte sumber. |
| `download_and_split_rows` | ZIP berisi beberapa bagian sesuai jumlah baris fisik. Mendukung gzip dan pengulangan header. Nilai kembalian menghitung jumlah bagian. |
| `upload_files` | Mengirim file lokal ke WebHDFS melalui operasi CREATE. Nilai kembalian menghitung byte sumber. |
| `upload_files_api` | Mengirim multipart POST dengan Bearer token dan mengembalikan daftar tujuan sesuai urutan input. |

## Sebelum dipakai

- Untuk mengaktifkan verifikasi TLS, arahkan `HDFS_FAST_DL_CA_BUNDLE` ke berkas PEM berisi sertifikat CA tepercaya. Tanpa variabel ini, konfigurasi lama menerima sertifikat tidak valid.
- Untuk ZIP AES-256, isi `password` dan `encryption="aes"`. Penggunaan `password` saja mempertahankan format lama ZipCrypto.
- Untuk file kosong, `upload_files_api` tetap mengembalikan path tujuan tanpa mengirim POST.
- API menerima potongan berurutan hingga 4 MiB per POST secara bawaan. Pastikan server menggabungkan potongan dengan benar sebelum mengunggah arsip besar.
- Sediakan ruang disk untuk semua file sumber dan ZIP baru selama proses berjalan.

Contoh pemanggilan dan cara menjalankan tes tersedia di [README](readme.md).
