from validator import validate_record

record = {
    "order_item_id": 1,
    "order_id": 101,
    "r_id": 20,
    "f_id": "fd32783",
    "price": 150,
    "quantity": 2,
    "line_amount": 300
}

# Test 1: Valid record
print("Test 1: Valid record")
print(validate_record("order_items", record))

# Test 2: Invalid quantity
invalid_quantity = record.copy()
invalid_quantity["quantity"] = -2

print("\nTest 2: Invalid quantity")
print(validate_record("order_items", invalid_quantity))

# Test 3: Empty food ID
invalid_food = record.copy()
invalid_food["f_id"] = ""

print("\nTest 3: Empty food ID")
print(validate_record("order_items", invalid_food))

# Test 4: Missing order ID
missing_order = record.copy()
del missing_order["order_id"]

print("\nTest 4: Missing order ID")
print(validate_record("order_items", missing_order))

# Test 5: Negative price
invalid_price = record.copy()
invalid_price["price"] = -150

print("\nTest 5: Negative price")
print(validate_record("order_items", invalid_price))