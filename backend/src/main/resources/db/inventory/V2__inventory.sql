CREATE TABLE stock(sku text PRIMARY KEY, supplied int NOT NULL, held int NOT NULL DEFAULT 0,
 allocated int NOT NULL DEFAULT 0, version bigint NOT NULL DEFAULT 0,
 CHECK(held>=0 AND allocated>=0 AND supplied>=held+allocated));
INSERT INTO stock(sku,supplied) VALUES ('BLUE',3000),('KEY',1000),('CAM',500);
CREATE TABLE reservation(oid uuid PRIMARY KEY, state text NOT NULL, lines jsonb NOT NULL);
