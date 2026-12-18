// OmniTV review demo: a tv-sources module (PROTOCOL.md v1) with web players for two Blender
// Foundation open movies (Creative Commons Attribution 3.0). It lets App Review try a
// tv-sources list and the web player without any third-party content.
// https://vibesapi.github.io/omnitv-demo/ is replaced by build.py with the address the site is hosted at.

const BASE = 'https://vibesapi.github.io/omnitv-demo/';

const FILMS = {
  tt1727587: { title: 'Sintel', page: 'player/sintel.html' },
  tt1254207: { title: 'Big Buck Bunny', page: 'player/bigbuckbunny.html' },
};

const empty = { items: [], next: null };

export default {
  protocol: 1,
  id: 'opendemo',
  name: 'Open Movies Demo',
  version: '1.0.0',
  site: BASE,
  description: 'Web players for Sintel and Big Buck Bunny (Blender Foundation, CC BY 3.0).',
  kinds: ['movie'],
  imdbIds: true,

  async catalog() { return empty; },
  async search() { return empty; },

  async meta(ctx, id) {
    const film = FILMS[String(id).split(':')[1]];
    return film ? { id, kind: 'movie', title: film.title } : null;
  },

  async streams(ctx, id) {
    const [kind, imdb] = String(id).split(':');
    const film = kind === 'movie' ? FILMS[imdb] : null;
    if (!film) return [];
    return [{
      type: 'embed',
      title: `${film.title} · Web player · English`,
      url: BASE + film.page,
      languages: ['English'],
    }];
  },
};
