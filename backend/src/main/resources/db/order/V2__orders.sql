CREATE TABLE orders (
 id uuid PRIMARY KEY, actor text NOT NULL, checkout uuid NOT NULL, state text NOT NULL,
 data jsonb NOT NULL, version bigint NOT NULL, due timestamptz,
 created timestamptz DEFAULT clock_timestamp(), UNIQUE(actor,checkout)
);
CREATE INDEX pending_timer ON orders(due) WHERE due IS NOT NULL;
CREATE INDEX order_feed ON orders(actor,created DESC);
CREATE TABLE product(sku text PRIMARY KEY, name text NOT NULL, price bigint CHECK(price>0));
INSERT INTO product VALUES ('BLUE','Studio headphones',1250),('KEY','Mechanical keyboard',3400),('CAM','Pocket camera',4900);
