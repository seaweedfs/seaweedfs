// Runs the scripts of the rendered users page on a small stand-in for the DOM.
// stdin: {page, escapeHtml, buckets, cases}, stdout: one result per case.
const vm = require('node:vm');
const { page, escapeHtml, buckets, cases } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const elements = {};
const radios = {};

function element(id) {
    return {
        id, value: '', checked: false, style: {}, options: [], children: [],
        get selectedOptions() { return this.options.filter(option => option.selected); },
        append(...nodes) { this.children.push(...nodes); },
        appendChild(node) { (node.tag === 'option' ? this.options : this.children).push(node); },
        replaceChildren(...nodes) { [this.options, this.children] = [nodes, []]; },
        set innerHTML(html) { this.replaceChildren(); },
        cloneNode() { return { ...this }; },
        setAttribute() {},
        addEventListener() {},
        reset() {},
    };
}

function getElementById(id) {
    if (!page.includes(`id="${id}"`)) return null;
    return elements[id] ||= element(id);
}

for (const [, id, body] of page.matchAll(/<select[^>]* id="(\w+)"[^>]*>(.*?)<\/select>/gs)) {
    getElementById(id).options = [...body.matchAll(/<option value="([^"]*)"/g)].map(m => ({ value: m[1], selected: false }));
}
for (const [, name, id, value] of page.matchAll(/<input[^>]* type="radio" name="(\w+)" id="(\w+)" value="(\w+)"/g)) {
    const radio = getElementById(id);
    const group = radios[name] ||= { checked: radio };
    radio.value = value;
    Object.defineProperty(radio, 'checked', {
        get: () => group.checked === radio,
        set: on => { if (on) group.checked = radio; },
    });
}

let user, answer, regrouped, saved, alerts, pageLoaded;
let policies = async () => ({});
Object.assign(globalThis, {
    window: globalThis,
    document: {
        getElementById,
        addEventListener(type, listener) { if (type === 'DOMContentLoaded') pageLoaded = listener; },
        createElement: tag => ({ ...element(''), tag }),
        querySelector: query => radios[query.match(/^input\[name="(\w+)"\]:checked$/)[1]].checked,
        querySelectorAll: query => {
            if (query !== '#editUnshownActions input:checked') throw new Error('unexpected query ' + query);
            return getElementById('editUnshownActions').children.flatMap(row => row.children).filter(node => node.checked);
        },
    },
    FormData: class { get() { return 'dev'; } },
    bootstrap: { Modal: class { show() {} static getInstance() { return { hide() {} }; } } },
    basePath: path => path,
    showAlert: message => alerts.push(message),
    alert() {},
    setTimeout() {},
    fetch: async (path, request) => {
        if (request) {
            if (path.startsWith('/api/groups/')) {
                user = { ...user, ...regrouped };
                return { ok: true };
            }
            saved = JSON.parse(request.body);
            return { ok: true, json: async () => ({ user: answer }) };
        }
        if (path === '/api/object-store/policies') return { ok: true, json: () => policies() };
        return { ok: true, json: async () => path.startsWith('/api/users/') ? user : {} };
    },
});
console.log = () => {}; // stdout has the results
console.error = (message, error) => { throw new Error(message, { cause: error }); };

for (const [, script] of page.matchAll(/<script[^>]*>(.*?)<\/script>/gs)) {
    vm.runInThisContext(script);
}
vm.runInThisContext(escapeHtml);
vm.runInThisContext('availableBuckets = ' + JSON.stringify(buckets) + '; populateBucketSelections();');

const select = (id, values) => getElementById(id).options.forEach(option => { option.selected = values.includes(option.value); });
const selected = id => getElementById(id).selectedOptions.map(option => option.value);

(async () => {
    const results = [];
    for (const c of cases) {
        [saved, alerts] = [undefined, []];
        const edit = !!c.actions;
        if (edit) {
            user = { actions: c.actions, policy_names: c.policies, ...c.details };
            answer = c.answer;
            if (c.listed) getElementById('editPolicies').options = c.listed.map(value => ({ value, selected: false }));
            if (c.slow) {
                // The list of policies comes when the page has nothing else to do any more.
                policies = () => new Promise(resolve => setImmediate(() => resolve({ policies: c.slow.map(name => ({ name })) })));
                pageLoaded();
            }
            await editUser('dev');
            getElementById('userDetailsContent').html = createUserDetailsContent({ username: 'dev', ...user });
            if (c.slow) await new Promise(resolve => setImmediate(() => setImmediate(resolve)));
        }
        const shown = { permissions: selected('editActions'), buckets: selected('editSelectedBuckets'), note: getElementById('editPoliciesNote').textContent };
        const note = getElementById('editPoliciesNote');
        for (regrouped of c.regrouped || []) {
            getElementById('editGroupSelect').value = 'devs';
            await (regrouped.groups.length ? addUserToGroupFromEdit() : removeUserFromGroupInEdit('devs'));
            (shown.regrouped ||= []).push(note.style.display === 'none' ? '' : note.textContent);
        }
        if (c.permissions) {
            getElementById(edit ? 'editSpecificBuckets' : 'specificBuckets').checked = !!c.buckets;
            getElementById(edit ? 'editAllBuckets' : 'allBuckets').checked = !c.buckets;
            select(edit ? 'editActions' : 'actions', c.permissions);
            select(edit ? 'editSelectedBuckets' : 'selectedBuckets', c.buckets || []);
        }
        await (edit ? handleUpdateUser() : handleCreateUser());
        results.push({ saved: saved ? saved.actions : null, policies: saved ? saved.policy_names : null, shown, alerts, details: edit ? getElementById('userDetailsContent').html : '' });
    }
    process.stdout.write(JSON.stringify(results));
})();
