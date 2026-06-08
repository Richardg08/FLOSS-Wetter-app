import androidx.annotation.NonNull;
import androidx.lifecycle.ViewModel;
import androidx.lifecycle.ViewModelProvider;

/**
 * Factory class required to instantiate the WeatherViewModel with constructor parameters.
 * Since Android's ViewModelProvider does not know how to pass the WeatherRepository
 * to the ViewModel natively, we must provide this factory.
 */
public class WeatherViewModelFactory implements ViewModelProvider.Factory {

    private final WeatherRepository repository;

    /**
     * @param repository The repository instance to inject into the ViewModel.
     */
    public WeatherViewModelFactory(WeatherRepository repository) {
        this.repository = repository;
    }

    @SuppressWarnings("unchecked")
    @NonNull
    @Override
    public <T extends ViewModel> T create(@NonNull Class<T> modelClass) {
        // Ensure the factory is only creating the expected ViewModel type
        if (modelClass.isAssignableFrom(WeatherViewModel.class)) {
            return (T) new WeatherViewModel(repository);
        }
        throw new IllegalArgumentException("Unknown ViewModel class: " + modelClass.getName());
    }
}