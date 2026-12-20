"""
Script nap nhanh file rds_mysql_init.sql len Amazon RDS MySQL (khong can cai DBeaver).
Yeu cau: pip install pymysql
"""

import getpass
import os
import pymysql

SQL_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "rds_mysql_init.sql")


def load_to_rds():
    host = input("Nhap RDS Endpoint (vd: jp-logistics-db.xxxx.ap-southeast-1.rds.amazonaws.com): ").strip()
    user = input("Nhap Master username [mac dinh: admin]: ").strip() or "admin"
    password = getpass.getpass("Nhap Master password: ")

    print(f"Dang ket noi toi {host}:3306 ...")
    conn = pymysql.connect(host=host, port=3306, user=user, password=password, autocommit=True)

    with open(SQL_PATH, "r", encoding="utf-8") as f:
        sql_content = f.read()

    # Tach tung cau lenh SQL theo dau cham phay
    statements = [s.strip() for s in sql_content.split(";") if s.strip() and not s.strip().startswith("--")]

    print(f"Dang thuc thi {len(statements)} cau lenh SQL...")
    with conn.cursor() as cur:
        for stmt in statements:
            cur.execute(stmt)

        # Kiem tra so luong ban ghi sau khi nap
        cur.execute("USE jp_logistics")
        for tbl in ["warehouses", "carriers", "orders", "shipments"]:
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            cnt = cur.fetchone()[0]
            print(f"  - Bang {tbl}: {cnt} ban ghi")

    conn.close()
    print("Hoan tat nap du lieu vao RDS MySQL!")


if __name__ == "__main__":
    load_to_rds()
