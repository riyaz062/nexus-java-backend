CREATE TABLE account(id text PRIMARY KEY, balance bigint NOT NULL DEFAULT 0,
 CHECK(balance>=0 OR id='funding'));
CREATE TABLE ledger_tx(id uuid PRIMARY KEY, oid uuid NOT NULL, kind text NOT NULL
 CHECK(kind IN ('FUND','DEBIT','REFUND')), amount bigint NOT NULL CHECK(amount>0),
 reverses uuid UNIQUE REFERENCES ledger_tx, UNIQUE(oid,kind),
 CHECK((kind='REFUND')=(reverses IS NOT NULL)));
CREATE TABLE entry(tx uuid REFERENCES ledger_tx, account text REFERENCES account,
 delta bigint NOT NULL CHECK(delta<>0), PRIMARY KEY(tx,account));
CREATE INDEX by_account ON entry(account);
CREATE TABLE payment(oid uuid PRIMARY KEY, state text NOT NULL, amount bigint NOT NULL, wallet text NOT NULL,
 debit uuid REFERENCES ledger_tx, refund uuid REFERENCES ledger_tx, after_balance bigint);
CREATE FUNCTION balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE transfer uuid;
BEGIN
 IF TG_TABLE_NAME='ledger_tx' THEN transfer:=NEW.id; ELSE transfer:=NEW.tx; END IF;
 IF NOT EXISTS (SELECT 1 FROM entry e JOIN ledger_tx t ON e.tx=t.id WHERE e.tx=transfer
 GROUP BY t.id,t.amount HAVING count(*)=2 AND sum(delta)=0 AND max(delta)=t.amount)
 THEN RAISE EXCEPTION 'unbalanced transaction'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER check_tx AFTER INSERT ON ledger_tx DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION balanced();
CREATE CONSTRAINT TRIGGER check_entry AFTER INSERT ON entry DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION balanced();
CREATE TRIGGER fixed_tx BEFORE UPDATE OR DELETE OR TRUNCATE ON ledger_tx FOR EACH STATEMENT EXECUTE FUNCTION immutable();
CREATE TRIGGER fixed_entry BEFORE UPDATE OR DELETE OR TRUNCATE ON entry FOR EACH STATEMENT EXECUTE FUNCTION immutable();
INSERT INTO account VALUES ('funding',-500000),('demo',500000);
INSERT INTO ledger_tx(id,oid,kind,amount) VALUES(gen_random_uuid(),gen_random_uuid(),'FUND',500000);
INSERT INTO entry SELECT id,'funding',-amount FROM ledger_tx UNION ALL SELECT id,'demo',amount FROM ledger_tx;
