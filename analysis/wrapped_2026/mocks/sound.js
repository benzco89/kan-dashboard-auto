// הפסקול של person.html. הקבצים עצמם ב-audio/ (לא בגיט: מוזיקה מיוצרת).
// שלוש אופציות מ-Google Lyria 3.5 (make_music.py, ריצה 47774086438, 2026-12-07).
// נקודות הלופ: על גבול תיבה לפי זיהוי קצב, אחרי הפתיח ולפני הדעיכה בסוף.
// לבחירה: person.html?snd=indie | disco | marimba. בלי פרמטר: TRACK למטה.
// null בכל אלה = אין פסקול: אין כפתור סאונד ואין בקשה לקובץ חסר.
window.SOUNDS = {
  indie:   {src: 'audio/indie.mp3',   loopStart: 7.988, loopEnd: 84.497},  // אינדי-אלקטרוני, ~117 BPM
  disco:   {src: 'audio/disco.mp3',   loopStart: 8.150, loopEnd: 84.149},  // נו-דיסקו, ~118 BPM
  marimba: {src: 'audio/marimba.mp3', loopStart: 6.664, loopEnd: 80.527},  // מרימבה/האוס רגוע, ~112 BPM
};
const TRACK = 'indie';   // נבחר ע"י בן, 2026-12-07
window.SOUND = SOUNDS[new URLSearchParams(location.search).get('snd')] || SOUNDS[TRACK] || null;
