from pathlib import Path
from deltalake import DeltaTable
import pyarrow.parquet as pq

print("\nBRONZE - BOOKINGS")

ids = []

for file in Path("data/bronze/SQL").glob("*.parquet"):
    table = pq.read_table(file)
    ids.extend(table["booking_id"].to_pylist())

print("Total records:", len(ids))
print("Unique booking IDs:", len(set(ids)))
print("Duplicate records:", len(ids) - len(set(ids)))

for layer in ["silver", "gold"]:
    print(f"\n{layer.upper()}")

    for folder in Path(f"data/{layer}").iterdir():
        if (folder / "_delta_log").exists():
            table = DeltaTable(str(folder)).to_pyarrow_table()

            print(f"{folder.name}: {table.num_rows} records")
            if layer == "gold":
                print(table.column_names)

            if folder.name == "DimBookings":
                ids = table["booking_id"].to_pylist()
                print("Unique bookings:", len(set(ids)))
                print("Duplicate bookings:", len(ids) - len(set(ids)))


from math import isclose

silver = DeltaTable("data/silver/DimBookings").to_pyarrow_table()

expected_bookings = silver.num_rows
expected_revenue = sum(silver["ticket_cost"].to_pylist())

print("\nGOLD RECONCILIATION")

for name in ["AirlinePerformance", "PassengerAnalysis", "RoutePerformance"]:

    gold = DeltaTable(f"data/gold/{name}").to_pyarrow_table()

    bookings = sum(gold["total_bookings"].to_pylist())
    revenue = sum(gold["total_revenue"].to_pylist())

    print(f"{name}: Bookings={bookings}, Revenue={revenue:.2f}")

    assert bookings == expected_bookings
    assert isclose(float(revenue), float(expected_revenue),
                   rel_tol=0, abs_tol=0.01)

    print("Validation passed")