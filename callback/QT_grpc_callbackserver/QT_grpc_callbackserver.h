#pragma once

#include <QtWidgets/QMainWindow>
#include "ui_QT_grpc_callbackserver.h"

#include "controller.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <QThread>
#include <QMap>
QT_BEGIN_NAMESPACE
namespace Ui { class QT_grpc_callbackserverClass; };
QT_END_NAMESPACE


class GetSpinBox1Reactor
    : public grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse> {
 public:
  GetSpinBox1Reactor();
  void OnDone() override;
  void OnCancel() override;
  void OnWriteDone(bool ok) override;
  void sendSpinBoxValue(int value);

 private:
  controller::GetSpinBox1Resopnse response;
};

class ControllerServiceImpl : public controller::Controller::CallbackService {
 public:
  grpc::ServerWriteReactor<controller::GetSpinBox1Resopnse>* GetSpinBox1(
      grpc::CallbackServerContext* context,
      const controller::GetSpinBox1Request* request) override;
};

class QT_grpc_callbackserver : public QMainWindow
{
    Q_OBJECT

public:
    QT_grpc_callbackserver(QWidget *parent = nullptr);
    ~QT_grpc_callbackserver();
    void SetCurrentReactor(GetSpinBox1Reactor* reactor);
    void FinishCurrentReactorService();
    void FinishCurrentReactorService(GetSpinBox1Reactor* reactor);
    void FinsihAllReactorServices();
    void ClearCurrentReactor();   
    void AddReactor(quint64 id, GetSpinBox1Reactor* reactor);
    void RemoveReactor(quint64 id);
    void RemoveReactor(GetSpinBox1Reactor* reactor);
    mutable std::mutex reactorMutex;  // 保护currentReactor的线程安全

public slots:
    void on_receive_qspinbox_valueChanged(int value);
    void on_shutdownButton_clicked();
signals:
    void send_value_changed(int value);
    void serverShutdownComplete();
    void shutdownRequested();
    

   private:
    Ui::QT_grpc_callbackserverClass* ui;
    void runServer();
    std::unique_ptr<grpc::Server> server;
    GetSpinBox1Reactor* currentReactor = nullptr;  // 保存当前活跃的reactor
    QMap<quint64, GetSpinBox1Reactor*> reactorMap;  // 保存所有活跃的reactor
    QThread *serverThread;
};




