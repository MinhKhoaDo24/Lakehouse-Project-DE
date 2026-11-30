import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, IntegerType, StringType


# 2. Khởi tạo kết nối Catalog
catalog = load_catalog(
    "polaris"
)

# 3. Kiểm tra kết nối cơ bản (Liệt kê Namespaces)
print("Kết nối thành công! Danh sách namespaces hiện tại:")
print(catalog.list_namespaces())

# 4. Test tạo Namespace và Table
test_ns = "test_pyiceberg_ns"
test_table = f"{test_ns}.sample_users"

if (test_ns,) not in catalog.list_namespaces():
    catalog.create_namespace(test_ns)
    print(f"Đã tạo namespace: {test_ns}")

schema = Schema(
    NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
    NestedField(field_id=2, name="name", field_type=StringType(), required=False),
)

if not catalog.table_exists(test_table):
    table = catalog.create_table(test_table, schema=schema)
    print(f"Đã tạo bảng: {test_table}")
else:
    table = catalog.load_table(test_table)

# 5. Test ghi và đọc dữ liệu (Kiểm tra quyền Storage / Vended Credentials)
df = pa.Table.from_pydict(
    {"id": [1, 2], "name": ["Alice", "Bob"]},
    schema=pa.schema([
        pa.field("id", pa.int32(), nullable=False),
        pa.field("name", pa.string(), nullable=True),
    ])
)
table.append(df)
print("Ghi dữ liệu thành công! Dữ liệu đọc lại từ Iceberg:")
print(table.scan().to_arrow().to_pydict())