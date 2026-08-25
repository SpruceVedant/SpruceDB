const revealItems = document.querySelectorAll('.reveal');

if ('IntersectionObserver' in window) {
  const revealObserver = new IntersectionObserver((entries, observer) => {
    for (const entry of entries) {
      if (!entry.isIntersecting) continue;
      entry.target.classList.add('is-visible');
      observer.unobserve(entry.target);
    }
  }, { threshold: 0.14, rootMargin: '0px 0px -6% 0px' });

  revealItems.forEach((item) => revealObserver.observe(item));
} else {
  revealItems.forEach((item) => item.classList.add('is-visible'));
}

const copyButton = document.querySelector('[data-copy-target]');

copyButton?.addEventListener('click', async () => {
  const target = document.getElementById(copyButton.dataset.copyTarget);
  if (!target) return;

  const originalLabel = copyButton.textContent;
  copyButton.disabled = true;
  copyButton.textContent = 'Copying';

  try {
    await navigator.clipboard.writeText(target.textContent);
    copyButton.textContent = 'Copied';
    copyButton.classList.add('is-copied');
  } catch {
    const selection = window.getSelection();
    const range = document.createRange();
    range.selectNodeContents(target);
    selection.removeAllRanges();
    selection.addRange(range);
    copyButton.textContent = 'Code selected';
  }

  window.setTimeout(() => {
    copyButton.disabled = false;
    copyButton.textContent = originalLabel;
    copyButton.classList.remove('is-copied');
  }, 1800);
});
