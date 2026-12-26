package controllers
import javax.inject._
import actors.WorkerActor._
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.pattern.{ask, AskTimeoutException}
import org.apache.pekko.util.Timeout
import play.api.mvc._
import play.api.libs.json.Json
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._

@Singleton
class CalculatorController @Inject()(cc: ControllerComponents,
                                    @Named("supervisor") supervisor: ActorRef)
                                    (implicit ec: ExecutionContext)
                                    extends AbstractController(cc) {
  implicit val timeout: Timeout = Timeout(3.seconds)

  def calculate(a: Int, b: Int): Action[AnyContent] = Action.async {
    (supervisor ? Calculate(a, b)).mapTo[Response].map {

        case Calculated(result) =>
          Ok(Json.obj("result" -> result))

        case CalculationFailed(reason) =>
          BadRequest(Json.obj("error" -> reason))
      }.recover {
        case _: AskTimeoutException =>
          GatewayTimeout(
            Json.obj("error" -> "Request timed out")
          )
      }
  }
}
