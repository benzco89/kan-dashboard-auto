// הפסקול של person.html. הקבצים עצמם ב-audio/ (לא בגיט: מוזיקה מיוצרת).
// שלוש אופציות מ-Google Lyria 3.5 (make_music.py, ריצה 47774086438, 2026-12-07).
// נקודות הלופ: על גבול תיבה לפי זיהוי קצב, אחרי הפתיח ולפני הדעיכה בסוף.
// לבחירה: person.html?snd=indie | disco | marimba. בלי פרמטר: TRACK למטה.
// null בכל אלה = אין פסקול: אין כפתור סאונד ואין בקשה לקובץ חסר.
window.SOUNDS = {
  indie:   {src: 'audio/indie.mp3',   loopStart: 7.988, loopEnd: 84.497},  // אינדי-אלקטרוני, ~117 BPM
  disco:   {src: 'audio/disco.mp3',   loopStart: 8.150, loopEnd: 84.149},  // נו-דיסקו, ~118 BPM
  marimba: {src: 'audio/marimba.mp3', loopStart: 6.664, loopEnd: 80.527},  // מרימבה/האוס רגוע, ~112 BPM
  // הפתיח של כאן חדשות ואחריו המשך שלו (Stable Audio 2.5 inpaint + מיקס ב-mix_kan_open.py). דו מז'ור, 120 BPM.
  // הפתיח מתנגן פעם אחת; הלופ: 20 תיבות על גבול תיבה (התיבות מתחילות ב-0.5 + 2k שניות).
  // intro: הכדור של הפתיח, חתוך לגובה (0-2 שניות, 720x1280, בלי קול), מתנגן עם ההתחלה של המוזיקה.
  // introFrom: הפריים של השער (kan_ball.jpg), אדום מלא עם הסמל; ב-0 יש פס לבן למעלה. המוזיקה מתחילה ב-0 (המכה ב-0.03),
  // והסרטון רץ מ-introFrom קצת לאט (0.88) כך שהסוף שלו, המסך האדום, נוחת עם המוזיקה
  kan:     {src: 'audio/kan_open.mp3', loopStart: 26.5, loopEnd: 66.5008, bpm: 120, intro: 'audio/kan_ball.mp4', introFrom: 0.24},
};
const TRACK = 'kan';     // נבחר ע"י בן, 2026-12-09 (calm12). קודם: indie, 2026-12-07
window.SOUND = SOUNDS[new URLSearchParams(location.search).get('snd')] || SOUNDS[TRACK] || null;
