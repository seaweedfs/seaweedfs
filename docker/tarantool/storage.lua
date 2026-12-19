box.watch('box.status', function()
    if box.info.ro then
        return
    end

    -- ====================================
    -- key_value space
    -- ====================================
    box.schema.create_space('key_value', {
        format = {
            { name = 'key', type = 'string' },
            { name = 'bucket_id', type = 'unsigned' },
            { name = 'value', type = 'string' }
        },
        if_not_exists = true,
        is_sync = true
    })

    -- create key_value space indexes
    box.space.key_value:create_index('id', {type = 'tree', parts = { 'key' }, unique = true, if_not_exists = true})
    box.space.key_value:create_index('bucket_id', { type = 'tree', parts = { 'bucket_id' }, unique = false, if_not_exists = true })

    -- ====================================
    -- filer_metadata space
    -- ====================================
    box.schema.create_space('filer_metadata', {
        format = {
            { name = 'directory', type = 'string' },
            { name = 'bucket_id', type = 'unsigned' },
            { name = 'name', type = 'string' },
            { name = 'expire_at', type = 'unsigned' },
            { name = 'data', type = 'string' }
        },
        if_not_exists = true,
        is_sync = true
    })

    -- create filer_metadata space indexes
    box.space.filer_metadata:create_index('id', {type = 'tree', parts = { 'directory', 'name' }, unique = true, if_not_exists = true})
    box.space.filer_metadata:create_index('bucket_id', { type = 'tree', parts = { 'bucket_id' }, unique = false, if_not_exists = true })
    box.space.filer_metadata:create_index('directory_idx', { type = 'tree', parts = { 'directory' }, unique = false, if_not_exists = true })
    box.space.filer_metadata:create_index('name_idx', { type = 'tree', parts = { 'name' }, unique = false, if_not_exists = true })
    box.space.filer_metadata:create_index('expire_at_idx', { type = 'tree', parts = { 'expire_at' }, unique = false, if_not_exists = true})
end)

-- functions for filer_metadata space
local filer_metadata = {
    delete_by_directory_idx = function(directory)
        local space = box.space.filer_metadata
        -- delete in batches: every commit waits for the replicas
        while true do
            local tuples = space.index.directory_idx:select({ directory }, { limit = 1000 })
            if #tuples == 0 then
                return true
            end
            box.atomic(function()
                for _, tuple in ipairs(tuples) do
                    space:delete({ tuple[1], tuple[3] })
                end
            end)
        end
    end,
    find_by_directory_idx_and_name = function(dirPath, startFileName, includeStartFile, limit)
        local iterator = includeStartFile and 'GE' or 'GT'
        local results = {}
        for _, tuple in box.space.filer_metadata.index.id:pairs({ dirPath, startFileName }, { iterator = iterator }) do
            if tuple[1] ~= dirPath or #results >= limit then
                break
            end
            results[#results + 1] = tuple
        end
        return results   -- already sorted by name
    end,
    is_expired = function(args, tuple)
        return (tuple[4] > 0) and (require('fiber').time() > tuple[4])
    end
}

-- register functions for filer_metadata space
rawset(_G, 'filer_metadata', filer_metadata)
local filer_metadata_public = { 'delete_by_directory_idx', 'find_by_directory_idx_and_name', 'is_expired' }

-- create persistent functions, set grants. Writes to _func/_priv are allowed on the leader
-- only: a follower would fail with READONLY and abort the app, so it gets them via replication.
box.watch('box.status', function()
    if box.info.ro then
        return
    end
    for _, name in ipairs(filer_metadata_public) do
        box.schema.func.create('filer_metadata.' .. name, { setuid = true, if_not_exists = true })
        box.schema.user.grant('storage', 'execute', 'function', 'filer_metadata.' .. name, { if_not_exists = true })
    end
end)
