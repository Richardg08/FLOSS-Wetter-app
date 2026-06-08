# FLOSS-Wetter-app
# test
eeeee


🧠 Person 3: ViewModel (Logik & Zustand)

Zuständig: [Dein Name]
Dieser Bereich bildet die Brücke zwischen der Benutzeroberfläche (UI - P1/P2) und der Datenschicht (API - P4). Die Hauptaufgabe des ViewModels ist es, die UI-Daten lebenszyklusbewusst (lifecycle-aware) zu speichern und zu verwalten. Das bedeutet: Daten gehen bei einer Bildschirmdrehung (Screen-Rotation) nicht verloren, und es werden keine unnötigen neuen API-Aufrufe getriggert.

📂 Kernkomponenten (Dateien)

WeatherViewModel.java: Die Hauptklasse. Enthält die Geschäftslogik der UI, nimmt Benutzeraktionen (von P2) entgegen und fordert Daten vom Repository (von P4) an.

WeatherViewModelFactory.java: Eine Factory-Klasse, die benötigt wird, um das ViewModel zu instanziieren und das WeatherRepository (Dependency Injection) sauber zu übergeben.

Resource.java: Eine generische Hilfsklasse (Resource<T>), die den aktuellen Zustand der Daten kapselt. Dies ist entscheidend für eine saubere Fehlerbehandlung.

🤝 Schnittstellen-Guide für das Team

➡️ Für Person 2 (UI & Logik): Wie du mit dem ViewModel interagierst

Das ViewModel ist so konzipiert, dass die UI niemals direkt auf die Daten zugreift, sondern sie beobachtet (Observer-Pattern).

ViewModel initialisieren:
Da das ViewModel das Repository benötigt, musst du die Factory verwenden:

WeatherRepository repository = new WeatherRepository(); // Von P4 bereitgestellt
WeatherViewModelFactory factory = new WeatherViewModelFactory(repository);
WeatherViewModel viewModel = new ViewModelProvider(this, factory).get(WeatherViewModel.class);


Zustand beobachten (Observer):
Beobachte die LiveData, um auf Änderungen zu reagieren. Die UI sollte ein einfacher "Switch" basierend auf dem Status sein:

viewModel.getWeatherState().observe(this, resource -> {
switch (resource.status) {
case LOADING:
// Zeige Lade-Spinner (ProgressBar)
break;
case SUCCESS:
// Verstecke Spinner, zeige Wetterdaten an: resource.data
break;
case ERROR:
// Verstecke Spinner, zeige Fehlermeldung (Snackbar/Toast): resource.message
break;
}
});


Wetterdaten abrufen (User Input):
Wenn der Benutzer auf den "Suchen"-Button klickt, rufe einfach diese Methode auf:

viewModel.fetchWeatherForCity("Frankfurt");


⬅️ Für Person 4 (API & Datenschicht): Wie das ViewModel deine Daten erwartet

Das ViewModel erwartet, dass die Repository-Schicht asynchron arbeitet und den Hauptthread (Main Thread) nicht blockiert.

Das ViewModel benötigt eine Instanz deines WeatherRepository, die über den Konstruktor (via Factory) injiziert wird.

Tritt ein Netzwerkfehler auf (z.B. 404 City not found, kein Internet), erwarte ich, dass das Repository diesen Fehler abfängt und an das ViewModel weitergibt, damit dieses den Resource.Status.ERROR für die UI setzen kann.