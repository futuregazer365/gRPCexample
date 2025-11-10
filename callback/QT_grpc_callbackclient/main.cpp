#include <QtCore/QCoreApplication>
#include "QT_grpc_callbackclient.h"
int main(int argc, char *argv[])
{
    QCoreApplication app(argc, argv);
    std::string target_str = "localhost:50051";
    grpc::ChannelArguments args;
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 60000);  // 每 60 秒发一次 ping
    auto channel = grpc::CreateCustomChannel(
        target_str, grpc::InsecureChannelCredentials(), args);
    ControllerClient client(channel);
    {
      auto reader = client.GetSpinBox1Async();
      auto reader2 = client.GetDoubleSpinBox1Async();
      while (!reader->IsDone() && !reader2->IsDone()) {
      }
    }
    std::cout << "1 GetSpinBox1Async completed." << std::endl;
    //return app.exec();
    return 0;
}
