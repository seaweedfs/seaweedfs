// Runs the scripts of the rendered users page on a small stand-in for the DOM.
// stdin: {page, buckets, cases}, stdout: one result per case.
const vm = require('node:vm');
const { page, buckets, cases } = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));

const elements = {};
const radios = {};

function element(id) {
    return {
        id, value: '', checked: false, style: {}, options: [], children: [],
        get selectedOptions() { return this.options.filter(option => option.selected); },
        append(...nodes) { this.children.push(...nodes); },
        appendChild(node) { (node.tag === 'option' ? this.options : this.children).push(node); },
        replaceChildren(...nodes) { [this.options, this.children] = [nodes, []]; },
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

let user, saved, alerts;
Object.assign(globalThis, {
    window: globalThis,
    document: {
        getElementById,
        addEventListener() {},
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
        if (request) saved = JSON.parse(request.body);
        return { ok: true, json: async () => path.startsWith('/api/users/') ? user : {} };
    },
});
console.error = (message, error) => { throw new Error(message, { cause: error }); };

for (const [, script] of page.matchAll(/<script[^>]*>(.*?)<\/script>/gs)) {
    vm.runInThisContext(script);
}
vm.runInThisContext('availableBuckets = ' + JSON.stringify(buckets) + '; populateBucketSelections();');

const select = (id, values) => getElementById(id).options.forEach(option => { option.selected = values.includes(option.value); });
const selected = id => getElementById(id).selectedOptions.map(option => option.value);

(async () => {
    const results = [];
    for (const c of cases) {
        [saved, alerts] = [undefined, []];
        const edit = !!c.actions;
        if (edit) {
            user = { actions: c.actions, policy_names: c.policies };
            if (c.listed) getElementById('editPolicies').options = c.listed.map(value => ({ value, selected: false }));
            await editUser('dev');
        }
        const shown = { permissions: selected('editActions'), buckets: selected('editSelectedBuckets') };
        if (c.permissions) {
            getElementById(edit ? 'editSpecificBuckets' : 'specificBuckets').checked = !!c.buckets;
            getElementById(edit ? 'editAllBuckets' : 'allBuckets').checked = !c.buckets;
            select(edit ? 'editActions' : 'actions', c.permissions);
            select(edit ? 'editSelectedBuckets' : 'selectedBuckets', c.buckets || []);
        }
        await (edit ? handleUpdateUser() : handleCreateUser());
        results.push({ saved: saved ? saved.actions : null, policies: saved ? saved.policy_names : null, shown, alerts });
    }
    process.stdout.write(JSON.stringify(results));
})();
