/**
 * A generic class that holds a value with its loading status.
 * This is the industry standard (recommended by Google Architecture Guidelines)
 * for encapsulating UI state and propagating errors from the Data layer to the UI layer.
 *
 * @param <T> The type of the data being wrapped (e.g., WeatherResponse).
 */
public class Resource<T> {

    public enum Status { SUCCESS, ERROR, LOADING }

    public final Status status;
    public final T data;
    public final String message;

    private Resource(Status status, T data, String message) {
        this.status = status;
        this.data = data;
        this.message = message;
    }

    /**
     * Creates a successful resource object containing the data.
     */
    public static <T> Resource<T> success(T data) {
        return new Resource<>(Status.SUCCESS, data, null);
    }

    /**
     * Creates an error resource object containing the error message.
     * Optionally holds previous data if caching is implemented.
     */
    public static <T> Resource<T> error(String message, T data) {
        return new Resource<>(Status.ERROR, data, message);
    }

    /**
     * Creates a loading resource object to indicate an ongoing background operation.
     * Optionally holds previous data to display while loading new data.
     */
    public static <T> Resource<T> loading(T data) {
        return new Resource<>(Status.LOADING, data, null);
    }
}