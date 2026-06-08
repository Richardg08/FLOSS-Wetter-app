import androidx.lifecycle.LiveData;
import androidx.lifecycle.MutableLiveData;
import androidx.lifecycle.ViewModel;

/**
 * The ViewModel for the Weather feature.
 * It survives configuration changes (like screen rotations) and manages the UI state.
 */
public class WeatherViewModel extends ViewModel {

    // The repository handles data operations (API calls, caching).
    // Injected via constructor to ensure testability and decouple from concrete implementation.
    private final WeatherRepository weatherRepository;

    // MutableLiveData is used internally to update the state.
    private final MutableLiveData<Resource<WeatherResponse>> weatherState = new MutableLiveData<>();

    /**
     * Constructor.
     * @param repository The repository provided by the architecture (P4's responsibility).
     */
    public WeatherViewModel(WeatherRepository repository) {
        this.weatherRepository = repository;
    }

    /**
     * Exposes the immutable LiveData to the UI (P2's responsibility).
     * The UI will observe this LiveData to react to state changes.
     * Hiding MutableLiveData prevents the UI from modifying the state directly.
     *
     * @return LiveData containing the encapsulated Resource state.
     */
    public LiveData<Resource<WeatherResponse>> getWeatherState() {
        return weatherState;
    }

    /**
     * Triggers the data fetching process.
     * Validates input and delegates the network request to the repository.
     *
     * @param cityName The name of the city to query.
     */
    public void fetchWeatherForCity(String cityName) {
        // 1. Input Validation
        if (cityName == null || cityName.trim().isEmpty()) {
            weatherState.setValue(Resource.error("City name cannot be empty. Please enter a valid city.", null));
            return;
        }

        // 2. Set UI to Loading state
        weatherState.setValue(Resource.loading(null));

        // 3. Request data from the Repository (P4)
        // Assuming the repository uses a callback mechanism for asynchronous operations in Java.
        weatherRepository.getWeather(cityName, new WeatherRepository.WeatherCallback() {
            @Override
            public void onSuccess(WeatherResponse response) {
                // Post success state back to the main thread
                weatherState.postValue(Resource.success(response));
            }

            @Override
            public void onError(String errorMessage) {
                // Post error state back to the main thread (e.g., "No internet" or "City not found")
                weatherState.postValue(Resource.error(errorMessage, null));
            }
        });
    }

    /**
     * Optional but recommended: Clean up resources when the ViewModel is destroyed.
     * Called automatically when the associated UI controller is definitively destroyed.
     */
    @Override
    protected void onCleared() {
        super.onCleared();
        // If the repository has ongoing RxJava subscriptions or active Call objects,
        // they should be cancelled here to prevent memory leaks.
        // e.g., weatherRepository.cancelPendingRequests();
    }
}