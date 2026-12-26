create table if not exists objects (
	bytes blob,
	id blob,
	put blob,
	primary key ((id), put)
) with clustering order by (put desc);

create table if not exists object_cache (
	cache blob,
	object blob,
	partition bigint,
	put blob,
	primary key ((partition), cache)
) with clustering order by (cache asc);

create table if not exists archive_queue (
	indexer blob,
	sequence bigint,
	payload blob,
	primary key ((indexer), sequence)
) with clustering order by (sequence asc);

create table if not exists index_queue (
	indexer blob,
	sequence bigint,
	payload blob,
	primary key ((indexer), sequence)
) with clustering order by (sequence asc);

create table if not exists logs (
	process blob,
	kind tinyint,
	position bigint,
	bytes blob,
	combined_position bigint,
	length int,
	stream tinyint,
	stream_position bigint,
	"timestamp" bigint,
	primary key ((process), kind, position)
) with clustering order by (kind asc, position asc);

create table if not exists log_cache (
 partition bigint,
 expires_at bigint,
 process blob,
 primary key ((partition), expires_at, process)
) with clustering order by (expires_at asc, process asc);

create table if not exists permissions (
	principal blob,
	resource blob,
	entry_hash blob,
	entry blob,
	expires_at bigint,
	primary key ((principal), resource, entry_hash)
);

create table if not exists failed_syncs (
	sync blob,
	expires_at bigint,
	primary key ((sync))
);
