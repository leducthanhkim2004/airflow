# Optima trên Amazon MWAA

Cấu hình dev dùng **Airflow 2.11.2, Python 3.12, Amazon provider 9.22.0**, region `ap-southeast-1`. AWS đã ngừng hỗ trợ Airflow 2.4.3 của dự án gốc. Bản 2.11.2 giữ API Airflow 2 mà DAG lịch sử đang dùng, gồm `DagRun.find` và truy vấn task instance. Xem [phiên bản MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html) và [cách cài dependencies](https://docs.aws.amazon.com/mwaa/latest/userguide/working-dags-dependencies.html).

## Chạy thử ở máy local

Chạy các lệnh từ thư mục `airflow`. Cần `uv`, Python 3.12 và AWS SAM CLI để kiểm tra template. Dùng lại môi trường Python 3.8 ở `../spark-app/.venv` để đóng gói các thư viện nội bộ Spark.

```sh
make setup
make test
make lint
make package
```

- `make test` tạo database SQLite riêng, chạy kiểm thử hai chế độ, chạy các DAG mặc định với client EMR giả lập rồi xóa database tạm.
- `make package` dùng `../spark-app/spark_env/dev.env` cho bản local, dựng các ZIP và kiểm tra bước đọc metadata. Lần tạo runtime đầu tiên cần truy cập GitHub và PyPI. Khi triển khai, script đọc lại giá trị trực tiếp từ CloudFormation.
- `dist/mwaa/` chứa DAG và requirements. `dist/spark/` và `dist/python38.tar.gz` dành cho EMR. Đừng upload cả workspace hoặc `.venv` lên MWAA.
- Sửa cấu hình ở [dags/optima_mwaa.yml](dags/optima_mwaa.yml). Các lệnh tạo gói sẽ ghi lại nội dung `dist/mwaa`.

## Triển khai dev lần đầu

**Có chi phí AWS.** Mẫu này tạo VPC riêng, hai subnet private khác AZ, một NAT Gateway dùng chung, S3 gateway endpoint, bucket MWAA có versioning và chặn public access, IAM execution role và MWAA `mw1.micro`. Webserver dùng `PUBLIC_ONLY`, đăng nhập qua AWS IAM. NAT và MWAA vẫn tính phí khi DAG đang tạm dừng. Một NAT là lựa chọn cho dev và không có dự phòng nếu AZ chứa NAT bị lỗi. Tham khảo [cấu hình mạng](https://docs.aws.amazon.com/mwaa/latest/userguide/networking-about.html), [execution role](https://docs.aws.amazon.com/mwaa/latest/userguide/mwaa-create-role.html) và [kích thước MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/environment-class.html).

1. Kiểm tra phiên AWS CLI và tài khoản trước khi tạo tài nguyên.

```sh
make aws-check
```

Nếu token hết hạn và đang dùng profile đăng nhập qua trình duyệt, chạy `make aws-login` rồi xác nhận trong trình duyệt. Lệnh này dùng [aws login](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html) và tự kiểm tra lại STS. Với IAM Identity Center, dùng `aws sso login --profile <profile>` cho profile SSO tương ứng.

Máy này dùng file `.aws-local.mk` được loại khỏi Git. File chỉ chứa tên profile và ID tài khoản dự kiến. Để chọn profile khác cho phiên shell, dùng `export AWS_PROFILE=ten-profile` rồi chạy lại `make aws-check`. Nếu STS trả về sai tài khoản, quá trình deploy sẽ dừng. Không lưu khóa AWS trong mã nguồn.

```sh
make spark-status
```

2. Nếu trạng thái là `CREATE_COMPLETE` hoặc `UPDATE_COMPLETE`, chuyển sang bước 3. Chỉ chạy `make spark-infra` nếu CloudFormation báo stack `spark-app-dev` không tồn tại. Lệnh triển khai template của `../spark-app` cho Glue, SSM, S3 và IAM của EMR. Tạo stack mới chỉ tạo database trống. Cần nạp dữ liệu nguồn trước khi chạy ETL.

3. Triển khai MWAA và các gói lên S3.

```sh
make deploy
```

Script tạo stack `optima-mwaa-dev-network`, dùng subnet private thứ nhất cho EMR, lấy tên role và bucket từ stack Spark, upload các file Spark vào prefix `dev/` của bucket infra, rồi đưa version ID của `requirements.txt` vào stack `optima-mwaa-dev`. Cuối cùng script upload DAG và in URL. Các file trùng key sẽ nhận phiên bản mới. Không chạy đồng thời với `make upload` của dự án Spark vì lệnh đó sẽ ghi đè gói đã bổ sung metadata.

4. Kiểm tra dữ liệu và chạy thủ công.

```sh
make check-data
```

Có thể chạy `make check-data` ngay khi stack Spark đã sẵn sàng, kể cả khi chưa có MWAA. Lệnh chỉ đọc tên bảng trên Glue và liệt kê đầy đủ các bảng còn thiếu. Nếu báo thiếu bảng, việc triển khai lại stack sẽ không tự nạp dữ liệu. Cần có `ompf`, `y1dpf` ở database prepared và `vw_loan_confi_d` ở database datamarts. Cần kiểm tra thêm quyền đọc S3 và dữ liệu tháng trước ngày chạy. Trong MWAA, mở Airflow UI, bật DAG manual và trigger với ngày có dữ liệu. Xem log nhiệm vụ trên CloudWatch, log EMR tại `s3://<InfraBucketName>/emr-logs/`. Bảng đích là `automated_cic_loan_info` trong database datamarts, phân vùng theo `business_date`. Chạy lại có thể ghi đè phân vùng.

| DAG mặc định | Cấu hình khi trigger |
| --- | --- |
| `cdp_t_optima_automated_cic_loan_manual` | `{"business_date":"2026-09-01"}` |
| `cdp_t_optima_monthly_hist_load` | `{"table":"automated_cic_loan","dates_to_process":["2026-08-01","2026-09-01"]}` |
| `cdp_t_optima_automated_cic_loan` | Lịch mặc định tắt. Đặt cron trong `schedules`, sau đó bật DAG trên UI. |

Ngày chạy dùng múi giờ `Asia/Manila`. Chế độ `spark-app` chỉ có job `automated_cic_loan`, không gọi Athena và không trigger validation. Chỉ bật lịch sau khi thống nhất quy tắc ngày chạy. Ví dụ `0 14 1 * *` chạy lúc 14 giờ ngày 1 dương lịch, kể cả ngày nghỉ.

Khi chỉ đổi DAG hoặc Spark, chạy `make update-code`. Khi đổi dependencies hoặc hạ tầng, chạy `make deploy`. Khi ngừng dùng, kiểm tra các cluster EMR và dừng cluster còn chạy, xóa stack MWAA trước rồi mới xóa stack network. Bucket MWAA được giữ lại. Các security group do EMR tạo có thể cần dọn riêng trước khi xóa VPC.

## Thư viện và runtime

- `dags/cdp_airflow_optima_dm_utils` cùng hai YAML CDP và ba file tạo DAG được chuyển từ `cdp_airflow_optima_dm`. Hai gói `cdp_airflow_emr_tasks` và `cdp_airflow_holiday_check` được lấy từ site-packages của thư mục nguồn, đều ở phiên bản 3.0.1. File requirements cũ ghi EMR Tasks 2.0.7. Mã ở đây đã điều chỉnh cho MWAA và chỉ giữ API mà DAG sử dụng. Không cần Nexus, proxy nội bộ, plugins.zip hoặc AWS key riêng.
- EMR dùng `emr-6.2.0` theo dự án Spark, một máy chính On-Demand và một máy core Spot `m5.xlarge`. Spot có thể bị thu hồi. Các task chỉ sử dụng cluster ID của lần chạy hiện tại. Có bước dọn cluster và [chính sách tự dừng sau 3600 giây idle](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-auto-termination-policy.html).
- Python 3.8.20 Linux x86_64 dành riêng cho Spark cũ. `xnl` 0.1.8 giới hạn Python dưới 3.9. Script bootstrap kiểm tra SHA-256 và giải nén runtime vào `/opt/optima`. Cần nâng cấp Spark và xnl trước khi dùng lâu dài trên production.
- `spark_app.zip` thay riêng file `spark_app/metadata.py` bằng [infra/spark_metadata.py](infra/spark_metadata.py) khi đóng gói để truyền database và đường dẫn bảng từ `DATAMARTS_DB`, `DATAMARTS_BUCKET` cho xnl. Không sửa repo Spark gốc. `spark_env.zip` chỉ chứa loader và các giá trị cấu hình được chọn. `deps.zip` được dựng bằng danh sách thư viện của Spark.
- Nếu tự upload gói local, đặt Airflow Variable `optima_emr_subnet_id` cho subnet EMR và kiểm tra bucket, role, checksum trong YAML đã đóng gói. `make deploy` tự điền các giá trị đó.

## Bật đủ 16 DAG CDP

Đặt `profile: cdp` trong [optima_mwaa.yml](dags/optima_mwaa.yml) để dùng bốn DAG chính, bốn manual, bốn validation, hai historical, migration và rollback. Hai chế độ dùng chung một số DAG ID. Tạm dừng các DAG liên quan và chờ các lần chạy cũ kết thúc trước khi chuyển.

1. Đặt `cdp_packages` thành `s3://<bucket>/<prefix>` chứa thư mục `cdp_spark_app_optima_dm/` với `cdp_optima_dm.zip` và `main.py` gốc nhận JSON. Chế độ này cần runtime CDP phù hợp, có thể đặt `custom_ami_id`. Gói CIC Loan của `../spark-app` chỉ hỗ trợ chế độ mặc định.
2. IAM mặc định chỉ cấp quyền MWAA và EMR cho luồng dev. Cấp thêm quyền cho execution role hoặc cấu hình `aws_conn_id` dùng role CDP để đọc SSM `/dev/db_name_dsp_gap_files_prepared`, chạy Athena, đọc Glue và S3 cho bảng `business_days`, ghi và đọc kết quả ở `s3://<InfraBucketName>/athena-results/`. Đặt Airflow Variable `cdp_athena_workgroup`. Role EC2 của EMR cần đọc gói CDP, tham số, dữ liệu và ghi bảng đích tương ứng.
3. Cấu hình cron trong `schedules` rồi chạy `make update-code`. Ví dụ `0 14 1-10 * *` cho CIC Loan cho phép kiểm tra ngày làm việc đầu tháng trong 10 ngày đầu. Bật các DAG validation trước DAG gọi chúng.
4. Migration và rollback chỉ chạy thủ công. Dùng `{"target_table":"automated_cic_loan_info"}` cho migration. Với rollback, chỉ định thêm `backup_table` đã xác minh. Các thao tác này có thể thay đổi dữ liệu và schema.
