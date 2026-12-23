CREATE TABLE IF NOT EXISTS stock (
    product text PRIMARY KEY,
    pieces  int NOT NULL CHECK (pieces >= 0)
);

CREATE TABLE IF NOT EXISTS orders (
    id        text PRIMARY KEY,
    product   text NOT NULL REFERENCES stock,
    email     text NOT NULL,
    cents     int NOT NULL,
    status    text NOT NULL,
    placed_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO stock VALUES ('kettle', 100000), ('last-lamp', 1) ON CONFLICT DO NOTHING;
