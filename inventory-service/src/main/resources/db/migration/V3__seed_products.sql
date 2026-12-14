-- Demo catalogue with fixed ids (listed in the README). The webcam has no stock, to demo OUT_OF_STOCK.
INSERT INTO product (id, sku, name, price, available_quantity, reserved_quantity, version) VALUES
    ('22222222-2222-2222-2222-222222222222', 'KB-001', 'Mechanical Keyboard',      89.99,  50, 0, 0),
    ('44444444-4444-4444-4444-444444444444', 'MS-001', 'Wireless Mouse',           29.99, 100, 0, 0),
    ('55555555-5555-5555-5555-555555555555', 'MN-001', '27-inch Monitor',         249.00,  20, 0, 0),
    ('66666666-6666-6666-6666-666666666666', 'HS-001', 'Noise-Cancelling Headset', 149.00, 30, 0, 0),
    ('77777777-7777-7777-7777-777777777777', 'CM-001', '4K Webcam',                99.00,   0, 0, 0);
