// Deletes a bucket with the functions of the pages on a small stand-in for the DOM.
// stdin: {script, users, warning, confirm, tableBucket, folders, failing}, stdout: {requests, shown, reloads}.
const vm = require('node:vm');
const { script, users, warning, confirm, tableBucket, folders, failing } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const nothing = () => {};
const requests = [];
const shown = [];
const hidden = {};
let reloads = 0;
let onConfirm;
let onDelete;
Object.assign(globalThis, {
    window: globalThis,
    location: { reload: () => reloads++ },
    addEventListener: nothing,
    setTimeout: run => run(),
    basePath: path => path,
    bootstrap: { Modal: class { static getInstance() { return new this(); } show() {} hide() {} } },
    document: { addEventListener: nothing, querySelector: () => null, querySelectorAll: () => folders.map(name => ({ value: '/buckets/' + name })), getElementById: id => ({ dataset: { bucketArn: 'arn:b' }, addEventListener: (event, run) => { hidden[id] = run; } }) },
    alert: message => shown.push(message),
    showAlert: message => shown.push(message),
    showConfirm: (message, run) => {
        shown.push(message);
        onConfirm = run;
    },
    showDeleteConfirm: (name, run) => { onDelete = run; },
    fetch: async (path, options) => {
        requests.push(options.method + ' ' + path);
        if (!path.endsWith('/permissions')) confirmDeleteBucket('picked-meanwhile');
        if (path.startsWith('/api/files/')) return { ok: true, json: async () => ({ deleted: folders.length, failed: 0, message: 'Deleted', buckets: (users || warning) && folders.map(bucket => ({ bucket, users_with_permissions: users, warning })) }) };
        if (failing?.[path] === 'lost') throw new Error('no answer');
        if (failing?.[path]) return { ok: false, json: async () => ({ error: failing[path] }) };
        return { ok: true, json: async () => path.endsWith('/permissions') ? {} : { bucket: 'b', message: 'Bucket deleted', users_with_permissions: users } };
    },
});
vm.runInThisContext(script);
confirmDeleteBucket('b');
(async () => {
    if (tableBucket) {
        vm.runInThisContext('s3tablesBucketDeleteModal = new bootstrap.Modal()');
        await deleteS3TablesBucket();
    } else if (folders?.length === 1) {
        await deleteFile('/buckets/' + folders[0]);
    } else if (folders) {
        confirmDeleteSelected();
        await onDelete();
    } else {
        await deleteBucket();
    }
    // The dialog is hidden while the request to remove the permissions is under way.
    const removal = confirm && onConfirm?.();
    hidden.globalConfirmModal?.();
    await removal;
    hidden.globalAlertModal?.();
    process.stdout.write(JSON.stringify({ requests, shown, reloads }));
})();
