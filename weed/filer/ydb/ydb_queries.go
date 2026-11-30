//go:build ydb

package ydb

import asql "github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"

const (
	upsertQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;
		DECLARE $name AS Utf8;
		DECLARE $meta AS String;
		DECLARE $expire_at AS Optional<uint32>;

		UPSERT INTO ` + asql.DEFAULT_TABLE + `
			(dir_hash, name, directory, meta, expire_at)
		VALUES
			($dir_hash, $name, $directory, $meta, $expire_at);`

	deleteQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;
		DECLARE $name AS Utf8;

		DELETE FROM ` + asql.DEFAULT_TABLE + ` 
		WHERE dir_hash = $dir_hash AND directory = $directory AND name = $name;`

	findQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;
		DECLARE $name AS Utf8;
		
		SELECT meta
		FROM ` + asql.DEFAULT_TABLE + ` 
		WHERE dir_hash = $dir_hash AND directory = $directory AND name = $name;`

	findBatchQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $keys AS List<Tuple<int64, Utf8, Utf8>>;

		SELECT directory, name, meta
		FROM ` + asql.DEFAULT_TABLE + `
		WHERE (dir_hash, directory, name) IN $keys;`

	deleteFolderChildrenQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;

		DELETE FROM ` + asql.DEFAULT_TABLE + ` 
		WHERE dir_hash = $dir_hash AND directory = $directory;`

	listDirectoryQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;
		DECLARE $start_name AS Utf8;
		DECLARE $prefix AS Utf8;
		DECLARE $limit AS Uint64;
		
		SELECT name, meta
		FROM ` + asql.DEFAULT_TABLE + `
		WHERE dir_hash = $dir_hash AND directory = $directory and name > $start_name and name LIKE $prefix ESCAPE '!'
		ORDER BY name ASC LIMIT $limit;`

	listInclusiveDirectoryQuery = `
		PRAGMA TablePathPrefix("%v");
		DECLARE $dir_hash AS int64;
		DECLARE $directory AS Utf8;
		DECLARE $start_name AS Utf8;
		DECLARE $prefix AS Utf8;
		DECLARE $limit AS Uint64;
		
		SELECT name, meta
		FROM ` + asql.DEFAULT_TABLE + `
		WHERE dir_hash = $dir_hash AND directory = $directory and name >= $start_name and name LIKE $prefix ESCAPE '!'
		ORDER BY name ASC LIMIT $limit;`
)
