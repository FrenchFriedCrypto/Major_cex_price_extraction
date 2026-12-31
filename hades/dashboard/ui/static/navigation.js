'use strict';

const menu = document.getElementById('desk-menu');
const destinations = document.getElementById('desk-destinations');
const narrowDesk = matchMedia('(max-width: 800px)');

function showDestinations(open) {
  menu.hidden = !narrowDesk.matches;
  menu.setAttribute('aria-expanded', String(open));
  destinations.hidden = narrowDesk.matches && !open;
}

menu.addEventListener('click', () => showDestinations(destinations.hidden));
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && narrowDesk.matches && !destinations.hidden) {
    showDestinations(false);
    menu.focus();
  }
});
narrowDesk.addEventListener('change', () => showDestinations(false));
showDestinations(false);
