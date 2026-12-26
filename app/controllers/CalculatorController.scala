package controllers
import javax.inject._
import actors.WorkerActor._
import akka.actor.ActorRef
import akka.pattern.{ask, AskTimeoutException}
import akka.util.Timeout
import play.api.mvc._
import play.api.libs.json.Json
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._
@Singleton
class CalculatorController @Inject()(cc: ControllerComponents,
    @Named("supervisor") supervisor: ActorRef)(implicit ec: ExecutionContext)
    extends AbstractController(cc) {
  implicit val timeout: Timeout = Timeout(3.seconds)
  def calculate(a: Int, b: Int): Action[AnyContent] = Action.async {
    (supervisor ? Calculate(a, b)).mapTo[Calculated]
      .map(response => Ok(Json.obj("result" -> response.result)))
      .recover { case _: AskTimeoutException =>
        GatewayTimeout(Json.obj("error" -> "Actor response timed out"))
      }
  }
}
