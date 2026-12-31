
1. Rangkuman Proyek (hdfs_fast_dl)

• Tujuan: Ekstensi Python (cp37 / Linux x86_64) berbasis Rust (PyO3 + Tokio) untuk transfer file berkecepatan tinggi antara HDFS (WebHDFS REST API) dan lokal tanpa bergantung pada JVM/Spark/Hadoop CLI maupun C compiler headers saat cross-compile dari macOS.
• Autentikasi & Jaringan: Menggunakan libloading untuk memuat libgssapi_krb5.so.2 secara dinamis saat runtime (SPNEGO Kerberos), menggunakan rustls (bebas masalah versi OpenSSL Linux), menonaktifkan proxy (no_proxy), serta mendukung sertifikat SSL self-signed (danger_accept_invalid_certs).
• 4 Fungsi Utama yang Diekspos ke Python:
	1. list_files(...): Memindai direktori & sub-direktori HDFS secara rekursif (?op=LISTSTATUS) dengan filter ekstensi file.
	2. download_and_zip(...): Mengunduh banyak file secara paralel per-chunk (?op=OPEN&offset=...&length=...) dan menggabungkannya ke 1 file .zip berenkripsi AES-256 dengan opsi rename (inner_names).
	3. download_and_split_rows(...): Mengunduh file (termasuk otomatis streaming decompress .gz), memecahnya berdasarkan jumlah baris (rows_per_file + opsi mempertahankan has_header), lalu mengemas tiap pecahannya ke 1 file .zip berenkripsi AES-256.
	4. upload_files(...): Mengunggah banyak file lokal ke HDFS secara paralel & async streaming (?op=CREATE&overwrite=...).
