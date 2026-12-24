// The menu that changes version, and the note on pages that are not of the newest release. Build.java fills in the lists.
(() => {
    const versions = /* versions */ [];
    const current = /* current */ '';

    const root = new URL(path_to_root + '../', location.href);
    const page = location.href.split(/[?#]/)[0].slice(new URL(path_to_root, location.href).href.length) || 'index.html';
    const address = version => new URL(version.name + '/' + (version.pages.includes(page) ? page : 'index.html'), root).href;

    const menu = document.createElement('select');
    menu.id = 'versions';
    menu.setAttribute('aria-label', 'Version');
    for (const version of versions) {
        const name = version.name === 'main' ? 'main (not released)' : version.name;
        menu.add(new Option(name, version.name, false, version.name === current));
    }
    menu.addEventListener('change', () => location.assign(address(versions[menu.selectedIndex])));
    document.querySelector('.right-buttons').prepend(menu);

    const newest = versions.find(version => version.name !== 'main');
    if (newest && newest.name !== current) {
        const note = document.createElement('p');
        note.id = 'other-version';
        note.append(current === 'main' ? 'This page is about a version that is not released yet. ' : `This page is about ${current}. `);
        const link = document.createElement('a');
        link.href = address(newest);
        link.textContent = `See ${newest.name}, the newest release`;
        note.append(link, '.');
        document.querySelector('main').prepend(note);
    }
})();
