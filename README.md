# Chạy Spark cục bộ bằng Docker Compose

> [English](./README.md)

Dựa trên [karlchris/spark-docker](https://karlchris.github.io/data-engineering/projects/spark-docker/).

1. Tìm GitHub và tải repository.
2. Thay thế các tệp trong đó bằng các tệp từ repository này.
3. Khởi động cụm
```bash
docker-compose up
```

4. Vào container master
```bash
docker exec -it spark-master /bin/bash
```

5. Khởi chạy pyspark
```bash
# trong shell bash của container master
pyspark
```

6. Sẽ hiện ra một liên kết. Mở liên kết đó để truy cập phiên bản web của Jupyter
```
http://127.0.0.1:8889/tree?token=...
```

Các dịch vụ của cụm hiện có thể truy cập cục bộ trong trình duyệt:

- http://localhost:8080 - WebUI của node master.
  - Worker phải hiển thị và có thể truy cập được.
  - Phiên Jupyter hiện tại phải xuất hiện dưới dạng một session PySparkSession. Nó phải được gán worker và cores.
- http://localhost:18080 - Spark history-server.
  - Lịch sử các job.
  - Xem log và thống kê tài nguyên cho mỗi lần chạy "Application" ("SparkSession").
