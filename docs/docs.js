const sections = [...document.querySelectorAll('.doc-section[id]')];
const tocLinks = [...document.querySelectorAll('.docs-toc a')];

if ('IntersectionObserver' in window) {
  const sectionObserver = new IntersectionObserver((entries) => {
    const visible = entries
      .filter((entry) => entry.isIntersecting)
      .sort((left, right) => left.boundingClientRect.top - right.boundingClientRect.top);

    if (visible.length === 0) return;
    const activeId = visible[0].target.id;
    tocLinks.forEach((link) => {
      link.classList.toggle('is-current', link.getAttribute('href') === `#${activeId}`);
    });
  }, { rootMargin: '-12% 0px -68% 0px' });

  sections.forEach((section) => sectionObserver.observe(section));
}

document.querySelectorAll('[data-copy]').forEach((button) => {
  button.addEventListener('click', async () => {
    const target = document.getElementById(button.dataset.copy);
    if (!target) return;

    const originalLabel = button.textContent;
    button.disabled = true;

    try {
      await navigator.clipboard.writeText(target.textContent);
      button.textContent = 'Copied';
      button.classList.add('is-copied');
    } catch {
      const selection = window.getSelection();
      const range = document.createRange();
      range.selectNodeContents(target);
      selection.removeAllRanges();
      selection.addRange(range);
      button.textContent = 'Selected';
    }

    window.setTimeout(() => {
      button.disabled = false;
      button.textContent = originalLabel;
      button.classList.remove('is-copied');
    }, 1600);
  });
});
