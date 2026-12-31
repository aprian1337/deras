# App screens

Read [ux.md](ux.md) first. People come back to these screens every day, so speed, density and predictability matter more than impact.

## Start from the object

Name the thing people work on: a video, an invoice, a patient, a route. That object gets the most space, and tools sit around it in the order they are used. A row of number tiles is rarely the object. Show a number only if someone acts on it, and put the action next to it.

## Tools can have a face

Used every day does not mean gray. People like opening tools with character: a calendar made of full color blocks, a training app with one huge number, a music player that takes the color of the cover.

- Pick the one moment people come for and make it a picture: the day as a wall of blocks, the route on a map, the seats of a room drawn as seats.
- Put strong color, large shapes and the drawing or photo there (craft.md, "A picture"). Keep tables, forms and settings calm around it.
- Check craft.md on color before you settle for a neutral shell. A quiet reference such as Linear works because of its content and its details; taking only its gray leaves you with gray.

## Layouts that already work

Find a real product with the same kind of object and copy its arrangement.

| The work | Arrangement | Look at |
| --- | --- | --- |
| Make something | Canvas in the middle, tools left, properties of the selection right, time or layers below | Figma, Descript, CapCut |
| Work through a queue | List left, detail right, keyboard to move and act | Linear, Superhuman |
| Look something up | Search first, dense results, detail without losing your place | Raycast, Stripe Dashboard |
| Watch something change | One main chart with a time range, then what explains it | Grafana, Plausible |
| Set something up | One column, grouped by question, saved as you go | Stripe, Vercel settings |

## Interaction

- Let people act on the thing itself: drag the edge, click the word, edit in place. A form field is the second way.
- Show the result at once and save in the background, with a quiet "Saved" and a way to undo. Ask for confirmation only when undo is impossible.
- Keep place and selection when a panel opens, a filter changes or the page reloads. Put them in the URL when they are worth sharing.
- Give frequent actions a shortcut and show it in the menu or tooltip.
- An icon alone is fine for play, undo, search and close. Others need a word.
- A disabled control should say why.

## States

| State | What good looks like |
| --- | --- |
| Loading | Keeps the final layout. After about a second it says what is happening |
| Long work | Progress, what is being done now, a way to cancel, and the rest of the screen still works |
| Empty | One sentence, one action, and if possible a sample to try |
| Error | Next to what failed, in plain words, with a retry. Typed text is never lost |
| Too much | Long names, 0 and 10,000 rows, missing pictures all still fit |

## Sample data

A new app needs data to be judged. Label it as sample data and use uneven, believable values. If the screen depends on the time of day, fix the clock at a busy moment and say so, or the first person to open it at night sees an empty day.

## Density

- Body text of 13 to 15px is fine on a desktop tool, 16px in phone inputs so the browser does not zoom.
- Rows of 32 to 44px. Align numbers right with tabular figures.
- Separate regions with space or a slight change of background. Boxes inside boxes slow scanning.
