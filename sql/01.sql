CREATE TABLE "t1" (
    id1 BIGINT NOT NULL,
    x BIGINT NOT NULL,
    a BIGINT NOT NULL
);

CREATE TABLE "t2" (
    id2 BIGINT NOT NULL,
    b BIGINT NOT NULL
);

CREATE VIEW "v1"
AS
    SELECT
        t1.x, COUNT(*) AS "match"
    FROM
        t1
    JOIN
        t2
    ON t1.id1 = t2.id2
    WHERE t1.a > 20 AND t2.b > 50
    GROUP BY t1.x;
