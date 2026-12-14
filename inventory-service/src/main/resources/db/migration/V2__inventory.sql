CREATE TABLE product (
    id                 UUID PRIMARY KEY,
    sku                VARCHAR(50)    NOT NULL UNIQUE,
    name               VARCHAR(200)   NOT NULL,
    price              NUMERIC(19, 2) NOT NULL CHECK (price > 0),
    -- The CHECKs are the last line of defence: stock can never go negative, whatever the code does.
    available_quantity INT            NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity  INT            NOT NULL CHECK (reserved_quantity >= 0),
    version            BIGINT         NOT NULL
);

CREATE TABLE reservation (
    id          UUID PRIMARY KEY,
    order_id    UUID        NOT NULL UNIQUE,
    status      VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED', 'RELEASED')),
    created_at  TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ
);

CREATE TABLE reservation_line (
    reservation_id UUID NOT NULL REFERENCES reservation (id),
    product_id     UUID NOT NULL REFERENCES product (id),
    quantity       INT  NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (reservation_id, product_id)
);
