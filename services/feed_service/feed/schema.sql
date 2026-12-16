PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS post_publication (
    authorId TEXT NOT NULL, clientOpId TEXT NOT NULL, requestHash TEXT NOT NULL,
    postId TEXT PRIMARY KEY NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('PENDING','PUBLISHED','COMPENSATING','CANCELLED')),
    text TEXT, createdAt TEXT, primaryNode INTEGER, replicaNode INTEGER,
    primarySaved INTEGER DEFAULT 0, replicaSaved INTEGER DEFAULT 0,
    feedIndexed INTEGER DEFAULT 0, missingNode INTEGER,
    leaseVersion INTEGER DEFAULT 0, leaseUntil REAL, updatedAt REAL,
    UNIQUE(authorId, clientOpId),
    CHECK(status != 'CANCELLED' OR text IS NULL),
    CHECK(status != 'PUBLISHED' OR (feedIndexed=1 AND (primarySaved OR replicaSaved)))
);
CREATE INDEX IF NOT EXISTS recovery_queue ON post_publication(status,leaseUntil);

CREATE TABLE IF NOT EXISTS feed_index (
    postId TEXT PRIMARY KEY REFERENCES post_publication(postId), createdAt TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS feed_order ON feed_index(createdAt DESC, postId DESC);

CREATE TABLE IF NOT EXISTS replication_log (
    objectType TEXT NOT NULL CHECK(objectType IN ('post','comment')),
    objectId TEXT NOT NULL, postId TEXT NOT NULL REFERENCES post_publication(postId),
    targetNode INTEGER NOT NULL CHECK(targetNode BETWEEN 0 AND 2),
    status TEXT NOT NULL CHECK(status IN ('MISSING','REPAIRED','CANCELLED')),
    PRIMARY KEY(objectType,objectId,targetNode)
);
CREATE INDEX IF NOT EXISTS by_parent ON replication_log(postId,status);

CREATE TABLE IF NOT EXISTS comment_operations (
    authorId TEXT NOT NULL, clientOpId TEXT NOT NULL, requestHash TEXT NOT NULL,
    objectType TEXT NOT NULL DEFAULT 'comment' CHECK(objectType='comment'),
    objectId TEXT NOT NULL UNIQUE, postId TEXT NOT NULL REFERENCES post_publication(postId),
    createdAt TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('PENDING','COMPLETED')),
    PRIMARY KEY(authorId,clientOpId)
);
CREATE INDEX IF NOT EXISTS comments_by_parent ON comment_operations(postId,status);

-- Конфликт не становится сетевым сбоем, даже если следующий PUT истёк по таймауту.
CREATE TABLE IF NOT EXISTS write_errors (
    objectId TEXT NOT NULL, targetNode INTEGER NOT NULL,
    PRIMARY KEY(objectId,targetNode)
);
