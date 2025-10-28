#include "QT_grpc_callbackserver.h"
QT_grpc_callbackserver* mainWindowPtr = nullptr;  // 全局指针，供服务实现类使用

QT_grpc_callbackserver::QT_grpc_callbackserver(QWidget *parent)
    : QMainWindow(parent)
    , ui(new Ui::QT_grpc_callbackserverClass())
{
    ui->setupUi(this);
    connect(ui->spinBox, &QSpinBox::valueChanged, this,
          &QT_grpc_callbackserver::on_receive_qspinbox_valueChanged);
    connect(ui->pushButton, &QPushButton::clicked, this,
            &QT_grpc_callbackserver::on_shutdownButton_clicked);
    connect(this, &QT_grpc_callbackserver::serverShutdownComplete, [this]() {
        ui->textEdit->append("Server shutdown complete.");
        ui->pushButton->setEnabled(true);
    });
    mainWindowPtr = this;  // 初始化全局指针
    runServer();
}

QT_grpc_callbackserver::~QT_grpc_callbackserver()
{
    serverThread->quit();
    delete ui; 
}

void QT_grpc_callbackserver::SetCurrentReactor(GetSpinBox1Reactor* reactor) {
    std::lock_guard<std::mutex> lock(reactorMutex);
    currentReactor = reactor;
}

void QT_grpc_callbackserver::FinishCurrentReactorService() 
{
    std::lock_guard<std::mutex> lock(reactorMutex);
    currentReactor->Finish(grpc::Status::OK);
}

void QT_grpc_callbackserver::FinishCurrentReactorService(
    GetSpinBox1Reactor* reactor) 
{ 
    std::lock_guard<std::mutex> lock(reactorMutex);
    for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
    if (it.value() == reactor) {
        it.value()->Finish(grpc::Status::OK);
      break;
    }
  }
}

void QT_grpc_callbackserver::FinsihAllReactorServices() 
{
  std::lock_guard<std::mutex> lock(reactorMutex);
  for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
      it.value()->Finish(grpc::Status::OK);
  }
}

void QT_grpc_callbackserver::ClearCurrentReactor() 
{
    std::lock_guard<std::mutex> lock(reactorMutex);
    currentReactor = nullptr;
}

void QT_grpc_callbackserver::AddReactor(quint64 id,
                                        GetSpinBox1Reactor* reactor) 
{
    std::lock_guard<std::mutex> lock(reactorMutex);
    reactorMap[id] = reactor;
}

void QT_grpc_callbackserver::RemoveReactor(quint64 id) 
{ 
    std::lock_guard<std::mutex> lock(reactorMutex);
    reactorMap.erase(reactorMap.find(id));
}

void QT_grpc_callbackserver::RemoveReactor(GetSpinBox1Reactor* reactor)
{
    std::lock_guard<std::mutex> lock(reactorMutex);
    for (auto it = reactorMap.begin(); it != reactorMap.end(); ++it) {
        if (it.value() == reactor) {
            reactorMap.erase(it);
            break;
        }
    }

}

void QT_grpc_callbackserver::on_shutdownButton_clicked() 
{
  if (reactorMap.size()) {
    ui->pushButton->setEnabled(false);  // 防止重复点击
    ui->textEdit->append("Shutting down server...");
    FinsihAllReactorServices();
    emit shutdownRequested();
    ui->textEdit->append("Shutdown initiated (will complete shortly)...");
  }  
  //if (currentReactor)
  //  {
  //      ui->pushButton->setEnabled(false);  // 防止重复点击
  //      ui->textEdit->append("Shutting down server...");
  //      FinishCurrentReactorService();
  //      emit shutdownRequested();
  //      ui->textEdit->append("Shutdown initiated (will complete shortly)...");
  //  }
}

void QT_grpc_callbackserver::runServer() {
    // 切勿阻塞主线程，影响UI响应
    serverThread = QThread::create([this]() {
    std::string server_address("0.0.0.0:50051");
    ControllerServiceImpl service;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    server = builder.BuildAndStart();  
    std::cout << "Async Reactor Server listening on " << server_address
              << std::endl;
    ui->textEdit->append("Async Reactor Server listening on " + QString(server_address.data()));
    
     // 添加 shutdown 处理
    QObject::connect(
        this, &QT_grpc_callbackserver::shutdownRequested,
        [this]() {  
          if (server) {     
            server->Shutdown(std::chrono::system_clock::now() +
                             std::chrono::milliseconds(1000));
            server->Wait();  // 等待直至服务器完全关闭
          }
          emit serverShutdownComplete();  // 通知UI
        }
        );
    
    server->Wait();// 等待直至服务器完全关闭
    });
    serverThread->start();

}

void QT_grpc_callbackserver::on_receive_qspinbox_valueChanged(int value) 
{
    QString str = QString::number(value);
    std::lock_guard<std::mutex> lock(reactorMutex);
    if (reactorMap.size()) {
        ui->textEdit->append(QString(u8"Has send message: ") + str);
        for (auto it = reactorMap.begin(); it != reactorMap.end(); it++) {
        it.value()->sendSpinBoxValue(value);  // 触发gRPC流式写入
        }
    } else {
        ui->textEdit->append(QString(u8"Client is not connected ") + str);
    }
    //if (currentReactor) {
    //  ui->textEdit->append(QString(u8"Has send message: ") + str);
    //    currentReactor->sendSpinBoxValue(value);  // 触发gRPC流式写入
    //} else {
    //  ui->textEdit->append(QString(u8"Client is not connected ") + str);
    //}
}

GetSpinBox1Reactor::GetSpinBox1Reactor()
{
    std::cout << "Client subscribed for logs (Async Reactor)." << std::endl;
}

void GetSpinBox1Reactor::OnDone() 
{ 
    if (mainWindowPtr) {
      //mainWindowPtr->ClearCurrentReactor();  // 通知UI清除引用
      mainWindowPtr->RemoveReactor(this);    // 从map中移除
    }
    delete this;
}

void GetSpinBox1Reactor::OnCancel()
{
  if (mainWindowPtr) {
    //mainWindowPtr->ClearCurrentReactor();  // 通知UI清除引用
    mainWindowPtr->RemoveReactor(this); 
    Finish(grpc::Status::OK);
  }
}

void GetSpinBox1Reactor::OnWriteDone(bool ok) 
{
  if (!ok) {
    Finish(grpc::Status::OK);
  }
  std::cout << "has written spinbox value to client." << std::endl;
}

void GetSpinBox1Reactor::sendSpinBoxValue(int value) 
{
    response.set_spinbox_value(value);
    StartWrite(&response); 
}

grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse>* ControllerServiceImpl::GetSpinBox1(
    grpc::CallbackServerContext* context,
    const controller::GetSpinBox1Request* request) 
{
  // 创建reactor时传入QT_grpc_callbackserver指针
    auto reactor = new GetSpinBox1Reactor();
    mainWindowPtr->SetCurrentReactor(reactor);
    mainWindowPtr->AddReactor(reinterpret_cast<quint64>(reactor), reactor);
    return reactor;
}
