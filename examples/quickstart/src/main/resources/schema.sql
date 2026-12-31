CREATE TABLE IF NOT EXISTS orders (
    id           text PRIMARY KEY,
    email        text NOT NULL,
    amount_cents int NOT NULL,
    status       text NOT NULL
);
