// Deletes a bucket with the functions of admin.js on a small stand-in for the DOM.
// stdin: {script, users, confirm}, stdout: {requests, shown}.
const vm = require('node:vm');
const { script, users, confirm } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const nothing = () => {};
const requests = [];
const shown = [];
Object.assign(globalThis, {
    window: globalThis,
    location: { reload: nothing },
    addEventListener: nothing,
    setTimeout: nothing,
    basePath: path => path,
    bootstrap: { Modal: class { static getInstance() { return new this(); } show() {} hide() {} } },
    document: { addEventListener: nothing, getElementById: () => ({ addEventListener: nothing }) },
    showAlert: message => shown.push(message),
    showConfirm: (message, onConfirm) => {
        shown.push(message);
        return confirm && onConfirm();
    },
    fetch: async (path, options) => {
        requests.push(options.method + ' ' + path);
        return { ok: true, json: async () => path.endsWith('/permissions') ? {} : { users_with_permissions: users } };
    },
});
vm.runInThisContext(script);
confirmDeleteBucket('b');
deleteBucket();
process.on('exit', () => process.stdout.write(JSON.stringify({ requests, shown })));
